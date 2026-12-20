//go:build unix

package srv

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// upgradeRole selects what the test binary does when an upgrade test starts
// it as a child process instead of running the tests.
const upgradeRole = "SRV_UPGRADE_TEST"

func TestMain(m *testing.M) {
	switch os.Getenv(upgradeRole) {
	case "":
		os.Exit(m.Run())
	case "child":
		os.Exit(upgradeChild())
	case "fail":
		os.Exit(3)
	case "hang":
		time.Sleep(time.Minute)
		os.Exit(4)
	case "app":
		os.Exit(upgradeApp())
	default:
		os.Exit(5)
	}
}

// upgradeChild takes over the listeners named by SRV_UPGRADE_TEST_LISTEN
// ("network address" per line), serves "child <pid>" on them, reports ready
// and runs until SIGTERM.
func upgradeChild() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	u, err := NewUpgrader(UpgradeConfig{PIDFile: os.Getenv("SRV_UPGRADE_TEST_PID"), Logger: slog.New(slog.DiscardHandler)})
	if err != nil || !u.HasParent() {
		fmt.Fprintln(os.Stderr, "child without a parent:", err)
		return 6
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, "child %d", os.Getpid())
	})}
	for line := range strings.Lines(os.Getenv("SRV_UPGRADE_TEST_LISTEN")) {
		network, address, _ := strings.Cut(strings.TrimSpace(line), " ")
		ln, err := u.Listen(ctx, network, address)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 7
		}
		go server.Serve(ln)
	}
	if err := u.Ready(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 8
	}
	<-ctx.Done()
	server.Close()
	return 0
}

// upgradeApp is a service that upgrades on SIGUSR2 or GET /upgrade. It prints
// "ready <pid> <addr>" once it can be upgraded, "slow <pid>" when a slow
// request arrives, and "exit <pid> <error>" when its App returns. A process
// started by an upgrade exits with status 3 before it is ready when
// SRV_UPGRADE_TEST_GEN2 is "fail".
func upgradeApp() int {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	u, err := NewUpgrader(UpgradeConfig{
		Signal:       syscall.SIGUSR2,
		PIDFile:      os.Getenv("SRV_UPGRADE_TEST_PID"),
		ReadyTimeout: 10 * time.Second,
		Logger:       logger,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 6
	}
	if u.HasParent() && os.Getenv("SRV_UPGRADE_TEST_GEN2") == "fail" {
		return 3
	}
	pid := strconv.Itoa(os.Getpid())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /pid", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, pid) })
	mux.HandleFunc("GET /slow", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Println("slow", pid)
		time.Sleep(time.Second)
		io.WriteString(w, pid)
	})
	mux.HandleFunc("GET /upgrade", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, u.Upgrade(r.Context()))
	})
	web := HTTP("127.0.0.1:0", &http.Server{Handler: mux}).Bind(u)
	app := mustNew(Config{
		Logger:          logger,
		ShutdownTimeout: 10 * time.Second,
		OnEvent: func(e Event) {
			if e.Kind == EventReady {
				go func() {
					waitUpgraderReady(u)
					fmt.Println("ready", pid, web.Addr())
				}()
			}
		},
	})
	app.Add(Serve("upgrader", u), Serve("http", web))
	ctx, stop := SignalContext(context.Background())
	defer stop()
	err = app.Run(ctx)
	fmt.Println("exit", pid, err)
	return 0
}

func waitUpgraderReady(u *Upgrader) {
	for {
		u.mu.Lock()
		ready := u.ready
		u.mu.Unlock()
		if ready {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// testUpgrader returns an upgrader whose Upgrade starts this test binary in
// the given role, taking over the listeners described by listen.
func testUpgrader(t *testing.T, role, listen string, cfg UpgradeConfig) *Upgrader {
	t.Helper()
	cfg.Path = os.Args[0]
	cfg.Args = []string{}
	cfg.Env = append(os.Environ(), upgradeRole+"="+role, "SRV_UPGRADE_TEST_LISTEN="+listen)
	cfg.Logger = slog.New(slog.DiscardHandler)
	u, err := NewUpgrader(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { u.Shutdown(context.Background()) })
	return u
}

func get(t *testing.T, client *http.Client, url string) string {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// childPID parses "child <pid>" and arranges for the child to be stopped.
func childPID(t *testing.T, body string) int {
	t.Helper()
	pid, err := strconv.Atoi(strings.TrimPrefix(body, "child "))
	if err != nil || !strings.HasPrefix(body, "child ") || pid == os.Getpid() {
		t.Fatalf("response %q is not from a child", body)
	}
	t.Cleanup(func() { syscall.Kill(pid, syscall.SIGTERM) })
	return pid
}

func TestUpgradeHandsOverListeners(t *testing.T) {
	dir, err := os.MkdirTemp("", "srv") // short enough for a socket path
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	pidFile := filepath.Join(dir, "pid")
	t.Setenv("SRV_UPGRADE_TEST_PID", pidFile) // the child writes it too
	u := testUpgrader(t, "child", "tcp 127.0.0.1:0\nunix "+sock, UpgradeConfig{PIDFile: pidFile})
	if u.HasParent() {
		t.Fatal("HasParent in the test process")
	}

	tcpLn, err := u.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unixLn, err := u.Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "parent")
	})}
	go server.Serve(tcpLn)
	go server.Serve(unixLn)
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	unixClient := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		},
	}}
	url := "http://" + tcpLn.Addr().String()
	if body := get(t, client, url); body != "parent" {
		t.Fatalf("before upgrade: %q", body)
	}

	if err := u.Upgrade(t.Context()); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Upgrade before Ready = %v, want ErrNotReady", err)
	}
	if err := u.Ready(); err != nil {
		t.Fatal(err)
	}
	if err := u.Ready(); err != nil {
		t.Fatalf("second Ready: %v", err)
	}
	if data, _ := os.ReadFile(pidFile); string(data) != fmt.Sprintln(os.Getpid()) {
		t.Fatalf("PID file = %q", data)
	}
	if err := u.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-u.Exit():
	default:
		t.Fatal("Exit is open after a successful upgrade")
	}
	if err := u.Wait(); !errors.Is(err, ErrUpgraded) {
		t.Fatalf("Wait = %v, want ErrUpgraded", err)
	}
	if err := u.Upgrade(t.Context()); !errors.Is(err, ErrUpgraded) {
		t.Fatalf("second Upgrade = %v, want ErrUpgraded", err)
	}
	// The old process stops serving; the sockets stay open in the child.
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	pid := childPID(t, get(t, client, url))
	if body := get(t, unixClient, "http://unix"); body != fmt.Sprintf("child %d", pid) {
		t.Fatalf("over the unix socket: %q", body)
	}
	if data, _ := os.ReadFile(pidFile); string(data) != fmt.Sprintln(pid) {
		t.Fatalf("PID file = %q, want the child's %d", data, pid)
	}
	u.Shutdown(t.Context())
	if _, err := os.Stat(pidFile); err != nil {
		t.Fatalf("Shutdown after the upgrade removed the child's PID file: %v", err)
	}
}

func TestUpgradeChildFailsBeforeReady(t *testing.T) {
	u := testUpgrader(t, "fail", "", UpgradeConfig{})
	ln, err := u.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := u.Ready(); err != nil {
		t.Fatal(err)
	}
	for range 2 { // a failure does not block the next attempt
		err := u.Upgrade(t.Context())
		if err == nil || !strings.Contains(err.Error(), "exited before it was ready") || !strings.Contains(err.Error(), "exit status 3") {
			t.Fatalf("Upgrade = %v", err)
		}
	}
	select {
	case <-u.Exit():
		t.Fatal("Exit closed after a failed upgrade")
	default:
	}
	// The listener still accepts in this process.
	go func() {
		if conn, err := net.Dial("tcp", ln.Addr().String()); err == nil {
			conn.Close()
		}
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}

func TestUpgradeReadyTimeout(t *testing.T) {
	u := testUpgrader(t, "hang", "", UpgradeConfig{ReadyTimeout: 200 * time.Millisecond})
	if err := u.Ready(); err != nil {
		t.Fatal(err)
	}
	if err := u.Upgrade(t.Context()); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "signal: killed") {
		t.Fatalf("Upgrade = %v, want a deadline and a killed process", err)
	}
}

func TestUpgradeInProgressAndShutdown(t *testing.T) {
	u := testUpgrader(t, "hang", "", UpgradeConfig{})
	if err := u.Ready(); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- u.Upgrade(context.Background()) }()
	for {
		u.mu.Lock()
		upgrading := u.upgrading
		u.mu.Unlock()
		if upgrading {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := u.Upgrade(t.Context()); !errors.Is(err, ErrUpgradeInProgress) {
		t.Fatalf("concurrent Upgrade = %v, want ErrUpgradeInProgress", err)
	}
	if err := u.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("Upgrade interrupted by Shutdown = %v, want context.Canceled", err)
	}
	if err := u.Upgrade(t.Context()); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Upgrade after Shutdown = %v, want ErrNotReady", err)
	}
	if err := u.Wait(); err != nil {
		t.Fatalf("Wait after Shutdown = %v", err)
	}
	if err := u.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

func TestUpgradeStartFailure(t *testing.T) {
	for _, cfg := range []UpgradeConfig{
		{Path: filepath.Join(t.TempDir(), "missing")},
		{Args: []string{}}, // os.Executable, which fails in its role below
	} {
		cfg.Logger = slog.New(slog.DiscardHandler)
		if cfg.Path == "" {
			cfg.Env = append(os.Environ(), upgradeRole+"=fail")
		}
		u, err := NewUpgrader(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := u.Ready(); err != nil {
			t.Fatal(err)
		}
		if err := u.Upgrade(t.Context()); err == nil {
			t.Fatalf("Upgrade with %+v succeeded", cfg)
		}
	}
}

func TestUpgradeUnfileableListener(t *testing.T) {
	u := testUpgrader(t, "child", "", UpgradeConfig{})
	good, err := u.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer good.Close()
	u.mu.Lock()
	u.listeners[&upgradeListener{Listener: pipeListener{}, u: u, key: listenKey{"pipe", "x"}}] = struct{}{}
	u.mu.Unlock()
	if err := u.Ready(); err != nil {
		t.Fatal(err)
	}
	if err := u.Upgrade(t.Context()); err == nil || !strings.Contains(err.Error(), "pipe x") {
		t.Fatalf("Upgrade = %v, want an error naming the listener", err)
	}
}

type pipeListener struct{ net.Listener }

// inheritEnv describes ready and the listeners to NewUpgrader as a parent
// would, using duplicates of their descriptors.
func inheritEnv(t *testing.T, ready *os.File, listeners map[string]net.Listener) {
	t.Helper()
	dup := func(f *os.File) int {
		fd, err := syscall.Dup(int(f.Fd()))
		if err != nil {
			t.Fatal(err)
		}
		return fd
	}
	state := upgradeState{Ready: dup(ready)}
	for address, ln := range listeners {
		f, err := ln.(*net.TCPListener).File()
		if err != nil {
			t.Fatal(err)
		}
		state.Listeners = append(state.Listeners, upgradeInherited{Network: "tcp", Address: address, FD: dup(f)})
		f.Close()
	}
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(upgradeEnv, string(data))
}

func TestUpgraderInheritsListeners(t *testing.T) {
	claimed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer claimed.Close()
	unclaimed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer unclaimed.Close()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	inheritEnv(t, w, map[string]net.Listener{"web": claimed, "unused": unclaimed})
	w.Close()

	u, err := NewUpgrader(UpgradeConfig{Listen: ListenConfig{KeepAlive: time.Minute}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if !u.HasParent() {
		t.Fatal("HasParent = false with inherited descriptors")
	}
	if _, ok := os.LookupEnv(upgradeEnv); ok {
		t.Fatalf("%s is still set", upgradeEnv)
	}
	ln, err := u.Listen(t.Context(), "tcp", "web")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if ln.Addr().String() != claimed.Addr().String() {
		t.Fatalf("inherited %v, want %v", ln.Addr(), claimed.Addr())
	}
	claimed.Close() // the inherited copy keeps the socket open
	go func() {
		if conn, err := net.Dial("tcp", ln.Addr().String()); err == nil {
			defer conn.Close()
			conn.Read(make([]byte, 1))
		}
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if sockopt(t, conn.(*net.TCPConn), syscall.SO_KEEPALIVE) == 0 {
		t.Fatal("keep-alive is not applied to an inherited listener's connection")
	}
	conn.Close()

	if err := u.Ready(); err != nil {
		t.Fatal(err)
	}
	if u.HasParent() {
		t.Fatal("HasParent after Ready")
	}
	b := make([]byte, 2)
	if n, _ := io.ReadFull(r, b); n != 1 || b[0] != 1 {
		t.Fatalf("parent read %d bytes %v, want the ready byte then EOF", n, b[:n])
	}
}

func TestUpgraderInheritFailures(t *testing.T) {
	t.Setenv(upgradeEnv, "{")
	if _, err := NewUpgrader(UpgradeConfig{}); err == nil {
		t.Fatal("NewUpgrader accepted a malformed description")
	}

	// A descriptor that is not a socket fails in Listen.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var fds [2]int
	for i := range fds {
		if fds[i], err = syscall.Dup(int(w.Fd())); err != nil {
			t.Fatal(err)
		}
	}
	w.Close()
	data, _ := json.Marshal(upgradeState{Ready: fds[0], Listeners: []upgradeInherited{{Network: "tcp", Address: "web", FD: fds[1]}}})
	t.Setenv(upgradeEnv, string(data))
	u, err := NewUpgrader(UpgradeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := u.Listen(t.Context(), "tcp", "web"); err == nil || !strings.Contains(err.Error(), "inherited listener tcp web") {
		t.Fatalf("Listen = %v", err)
	}
	u.Shutdown(t.Context())
}

func TestUpgraderReadyParentGone(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	inheritEnv(t, w, nil)
	w.Close()
	r.Close()
	u, err := NewUpgrader(UpgradeConfig{PIDFile: filepath.Join(t.TempDir(), "missing", "pid")})
	if err != nil {
		t.Fatal(err)
	}
	err = u.Ready()
	if err == nil || !strings.Contains(err.Error(), "notify the parent") || !strings.Contains(err.Error(), "write PID file") {
		t.Fatalf("Ready = %v", err)
	}
}

func TestUpgraderShutdownWithParent(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	inheritEnv(t, w, map[string]net.Listener{"web": ln})
	w.Close()
	u, err := NewUpgrader(UpgradeConfig{})
	if err != nil {
		t.Fatal(err)
	}
	// A process that shuts down before it is ready closes the pipe without
	// signaling, so the parent sees it fail.
	u.Shutdown(t.Context())
	if n, err := r.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("parent read %d, %v; want EOF", n, err)
	}
	if u.HasParent() {
		t.Fatal("HasParent after Shutdown")
	}
}

func TestUpgraderPIDFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "srv.pid")
	u, err := NewUpgrader(UpgradeConfig{PIDFile: path, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	u.SetReady(false)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("PID file written before readiness: %v", err)
	}
	u.SetReady(true)
	if data, _ := os.ReadFile(path); string(data) != fmt.Sprintln(os.Getpid()) {
		t.Fatalf("PID file = %q", data)
	}
	u.Shutdown(t.Context())
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Shutdown left the PID file: %v", err)
	}

	// A PID file that another process replaced is left alone.
	if err := os.WriteFile(path, []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	removePIDFile(path)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("removePIDFile removed another process's file: %v", err)
	}

	var logs strings.Builder
	bad, err := NewUpgrader(UpgradeConfig{PIDFile: filepath.Join(path, "pid"), Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	bad.SetReady(true)
	if !strings.Contains(logs.String(), "write PID file") {
		t.Fatalf("logs = %q", logs.String())
	}
	if err := writePIDFile(t.TempDir()); err == nil {
		t.Fatal("writePIDFile replaced a directory")
	}
}

// An App with the upgrader as an endpoint upgrades on its signal and shuts
// down cleanly once the new process is ready.
func TestUpgradeApp(t *testing.T) {
	u := testUpgrader(t, "child", "tcp 127.0.0.1:0", UpgradeConfig{Signal: syscall.SIGUSR1})
	web := HTTP("127.0.0.1:0", &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "parent")
	})}).Bind(u)
	var logs syncBuffer
	app := mustNew(Config{
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
		OnEvent: func(e Event) {
			if e.Kind == EventReady {
				go func() {
					waitUpgraderReady(u)
					syscall.Kill(os.Getpid(), syscall.SIGUSR1)
				}()
			}
		},
	})
	app.Add(Serve("upgrader", u), Serve("http", web))
	if err := u.Start(t.Context()); err != nil { // a second Start does not register twice
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := app.Run(ctx); err != nil {
		t.Fatalf("Run = %v, want a clean shutdown after the upgrade", err)
	}
	if !strings.Contains(logs.String(), "handed over to an upgraded process") {
		t.Fatalf("logs = %s", logs.String())
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	childPID(t, get(t, client, "http://"+web.Addr().String()))
	if err := u.Start(t.Context()); err != nil { // Start after Shutdown does nothing
		t.Fatal(err)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// lineWaiter collects the output lines of a process tree and waits for the
// first line with a prefix, in any order.
type lineWaiter struct {
	t       *testing.T
	lines   chan string
	pending []string
}

func newLineWaiter(t *testing.T, r io.Reader) *lineWaiter {
	w := &lineWaiter{t: t, lines: make(chan string, 64)}
	go func() {
		defer close(w.lines)
		scanner := bufio.NewScanner(r)
		for scanner.Scan() {
			w.lines <- scanner.Text()
		}
	}()
	return w
}

func (w *lineWaiter) expect(prefix string) []string {
	w.t.Helper()
	for i, line := range w.pending {
		if strings.HasPrefix(line, prefix) {
			w.pending = append(w.pending[:i], w.pending[i+1:]...)
			return strings.Fields(line)
		}
	}
	timeout := time.After(20 * time.Second)
	for {
		select {
		case line, ok := <-w.lines:
			if !ok {
				w.t.Fatalf("output ended before %q; unmatched: %q", prefix, w.pending)
			}
			if strings.HasPrefix(line, prefix) {
				return strings.Fields(line)
			}
			w.pending = append(w.pending, line)
		case <-timeout:
			w.t.Fatalf("no line %q; unmatched: %q", prefix, w.pending)
		}
	}
}

// startUpgradeApp starts the test binary as an upgradeApp service and
// returns its output and the first generation's PID and address.
func startUpgradeApp(t *testing.T, env ...string) (*lineWaiter, *exec.Cmd, string, string) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(append(os.Environ(), upgradeRole+"=app"), env...)
	cmd.Stdout, cmd.Stderr = w, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w.Close()
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	lines := newLineWaiter(t, r)
	ready := lines.expect("ready ")
	return lines, cmd, ready[1], ready[2]
}

func killLater(t *testing.T, pid string) {
	n, _ := strconv.Atoi(pid)
	t.Cleanup(func() { syscall.Kill(n, syscall.SIGKILL) })
}

// A real binary upgrade: the first generation takes SIGUSR2, hands its
// listener to a new process and drains, finishing a request already in
// flight, while new connections keep being served without a failure.
func TestUpgradeEndToEnd(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "app.pid")
	lines, cmd, pid1, addr := startUpgradeApp(t, "SRV_UPGRADE_TEST_PID="+pidFile)
	base := "http://" + addr
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}

	// Steady load on fresh connections across the handoff.
	var served, failed atomic.Int64
	var seen sync.Map
	stop := make(chan struct{})
	var load sync.WaitGroup
	load.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			resp, err := client.Get(base + "/pid")
			if err != nil {
				failed.Add(1)
				t.Errorf("request during upgrade: %v", err)
				time.Sleep(10 * time.Millisecond)
				continue
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			seen.Store(string(body), true)
			served.Add(1)
			time.Sleep(2 * time.Millisecond)
		}
	})

	slow := make(chan string, 1)
	go func() {
		resp, err := client.Get(base + "/slow")
		if err != nil {
			slow <- err.Error()
			return
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		slow <- fmt.Sprint(resp.StatusCode, " ", string(body))
	}()
	lines.expect("slow " + pid1)
	n1, _ := strconv.Atoi(pid1)
	if err := syscall.Kill(n1, syscall.SIGUSR2); err != nil {
		t.Fatal(err)
	}
	ready := lines.expect("ready ")
	pid2 := ready[1]
	killLater(t, pid2)
	if pid2 == pid1 || ready[2] != addr {
		t.Fatalf("second generation %s on %s, first %s on %s", pid2, ready[2], pid1, addr)
	}
	if got := <-slow; got != "200 "+pid1 {
		t.Fatalf("in-flight request: %q, want 200 from %s", got, pid1)
	}
	if exit := lines.expect("exit " + pid1); strings.Join(exit[2:], " ") != "<nil>" {
		t.Fatalf("first generation: %q", exit)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("first generation exit: %v", err)
	}
	// Keep the load going until it has reached the second generation.
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if _, ok := seen.Load(pid2); ok {
			break
		}
	}
	close(stop)
	load.Wait()
	if _, ok := seen.Load(pid2); !ok || failed.Load() != 0 {
		t.Fatalf("served %d, failed %d, second generation seen %v", served.Load(), failed.Load(), ok)
	}
	if body := get(t, client, base+"/pid"); body != pid2 {
		t.Fatalf("after upgrade served by %q, want %s", body, pid2)
	}
	if data, _ := os.ReadFile(pidFile); strings.TrimSpace(string(data)) != pid2 {
		t.Fatalf("PID file = %q, want %s", data, pid2)
	}

	n2, _ := strconv.Atoi(pid2)
	if err := syscall.Kill(n2, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if exit := lines.expect("exit " + pid2); strings.Join(exit[2:], " ") != "<nil>" {
		t.Fatalf("second generation: %q", exit)
	}
	if _, err := os.Stat(pidFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("PID file after the last generation stopped: %v", err)
	}
}

// A new process that fails before it is ready leaves the old one serving.
func TestUpgradeEndToEndChildFails(t *testing.T) {
	lines, cmd, pid1, addr := startUpgradeApp(t, "SRV_UPGRADE_TEST_GEN2=fail")
	base := "http://" + addr
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for range 2 {
		if body := get(t, client, base+"/upgrade"); !strings.Contains(body, "exited before it was ready") {
			t.Fatalf("upgrade: %q", body)
		}
		if body := get(t, client, base+"/pid"); body != pid1 {
			t.Fatalf("served by %q, want %s", body, pid1)
		}
	}
	n1, _ := strconv.Atoi(pid1)
	if err := syscall.Kill(n1, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if exit := lines.expect("exit " + pid1); strings.Join(exit[2:], " ") != "<nil>" {
		t.Fatalf("exit: %q", exit)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}
