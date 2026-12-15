package srv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

var (
	// ErrUpgraded reports that a new process took over the listening
	// sockets. Upgrader.Wait returns it, and an App treats an endpoint that
	// exits with it as a request to shut down cleanly.
	ErrUpgraded = errors.New("srv: process upgraded")
	// ErrUpgradeInProgress reports an Upgrade while another one is waiting
	// for its new process.
	ErrUpgradeInProgress = errors.New("srv: upgrade in progress")
	// ErrUpgradeUnsupported reports an Upgrade on a platform without
	// listener inheritance. The Upgrader still listens there.
	ErrUpgradeUnsupported = errors.New("srv: upgrade is not supported on this platform")
)

// upgradeEnv names the environment variable that describes the inherited
// file descriptors to a new process.
const upgradeEnv = "SRV_UPGRADE_FDS"

// UpgradeConfig controls an Upgrader.
type UpgradeConfig struct {
	// Signal, if not nil, triggers Upgrade while the Upgrader runs as an App
	// endpoint, between its Start and Shutdown. syscall.SIGUSR2 is usual.
	Signal os.Signal `yaml:"-" json:"-"`
	// Path is the binary to start. The default is os.Executable, resolved
	// at each Upgrade, so a binary replaced on disk is the one started.
	Path string `yaml:"path" json:"path" env:"PATH" usage:"binary started by an upgrade; empty for the running executable"`
	// Args are the new process's arguments, without the program name. Nil
	// passes os.Args[1:].
	Args []string `yaml:"args" json:"args" env:"ARGS" usage:"arguments of the binary started by an upgrade; empty for the current ones"`
	// Env is the new process's environment. Nil passes os.Environ().
	Env []string `yaml:"-" json:"-"`
	// ReadyTimeout bounds the wait for the new process to become ready.
	// The process is killed when it expires. The default is one minute.
	ReadyTimeout time.Duration `yaml:"ready_timeout" json:"ready_timeout" env:"READY_TIMEOUT" default:"1m" usage:"time allowed for an upgraded process to become ready"`
	// PIDFile, if set, receives the process ID when the process becomes
	// ready, so that a supervisor can signal the current generation.
	PIDFile string `yaml:"pid_file" json:"pid_file" env:"PID_FILE" usage:"file that receives the process ID once ready; empty for none"`
	// Listen configures the sockets that are not inherited. Inherited
	// sockets keep the options their creator set, and the keep-alive
	// settings are applied to their accepted connections.
	Listen ListenConfig `yaml:"listen" json:"listen" env:"LISTEN"`
	// Logger receives upgrade events. The default is slog.Default().
	Logger *slog.Logger `yaml:"-" json:"-"`
}

// Upgrader replaces a running process with a new binary without refusing
// connections. Endpoints get their listeners from it through Binder: a
// process started by Upgrade inherits every open listener and gets it back
// by network and address, and a first start listens afresh. Create it with
// NewUpgrader.
//
// The handoff runs in three steps. Upgrade starts the new process with the
// listening sockets; the new process calls Ready, directly or through
// SetReady when it runs as an App endpoint, which writes the PID file and
// signals the old process; the old process then closes Exit and, as an App
// endpoint, returns ErrUpgraded from Wait, so its App drains and shuts down
// as usual while the new process accepts on the same sockets.
//
// Upgrade needs Unix. Elsewhere Listen falls back to ListenConfig and
// Upgrade returns ErrUpgradeUnsupported.
type Upgrader struct {
	cfg UpgradeConfig

	mu        sync.Mutex
	inherited map[listenKey][]*os.File // sockets from the parent not yet claimed
	listeners map[*upgradeListener]struct{}
	parent    *os.File // write end of the parent's ready pipe
	ready     bool
	upgrading bool
	upgraded  bool
	stopped   bool
	cancel    context.CancelFunc // cancels the upgrade in flight
	exit      chan struct{}      // closed once a new process is ready
	done      chan struct{}      // closed by Shutdown
	signals   chan os.Signal
}

type listenKey struct{ network, address string }

// NewUpgrader returns an upgrader. In a process started by Upgrade it takes
// over the inherited sockets and the ready pipe, and removes their
// description from the environment so that its own children do not see it.
func NewUpgrader(cfg UpgradeConfig) (*Upgrader, error) {
	if cfg.ReadyTimeout <= 0 {
		cfg.ReadyTimeout = time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	u := &Upgrader{
		cfg:       cfg,
		listeners: make(map[*upgradeListener]struct{}),
		exit:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	var err error
	if u.inherited, u.parent, err = inherit(); err != nil {
		return nil, err
	}
	return u, nil
}

// HasParent reports whether the process was started by Upgrade and has yet
// to call Ready.
func (u *Upgrader) HasParent() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.parent != nil
}

// Listen returns the listener inherited for network and address, or opens a
// new one with UpgradeConfig.Listen. Upgrade passes the listener to the next
// process until it is closed.
func (u *Upgrader) Listen(ctx context.Context, network, address string) (net.Listener, error) {
	key := listenKey{network, address}
	u.mu.Lock()
	var file *os.File
	if files := u.inherited[key]; len(files) > 0 {
		file = files[0]
		u.inherited[key] = files[1:]
	}
	u.mu.Unlock()

	l := &upgradeListener{u: u, key: key}
	if file == nil {
		ln, err := u.cfg.Listen.Listen(ctx, network, address)
		if err != nil {
			return nil, err
		}
		l.Listener = ln
	} else {
		ln, err := net.FileListener(file)
		file.Close()
		if err != nil {
			return nil, fmt.Errorf("srv: inherited listener %s %s: %w", network, address, err)
		}
		l.Listener = ln
		l.keepAlive = u.cfg.Listen.customKeepAlive()
	}
	u.mu.Lock()
	u.listeners[l] = struct{}{}
	u.mu.Unlock()
	return l, nil
}

// Ready marks the process ready to serve. It closes the inherited sockets
// that no Listen claimed, writes the PID file and tells the parent, if
// any, to shut down. Upgrade fails until Ready has been called. Calls after
// the first do nothing.
func (u *Upgrader) Ready() error {
	u.mu.Lock()
	if u.ready {
		u.mu.Unlock()
		return nil
	}
	u.ready = true
	unused, parent := u.inherited, u.parent
	u.inherited, u.parent = nil, nil
	u.mu.Unlock()

	for _, files := range unused {
		for _, f := range files {
			f.Close()
		}
	}
	var failures []error
	if u.cfg.PIDFile != "" {
		failures = append(failures, writePIDFile(u.cfg.PIDFile))
	}
	if parent != nil {
		if _, err := parent.Write([]byte{1}); err != nil {
			failures = append(failures, fmt.Errorf("srv: notify the parent process: %w", err))
		}
		parent.Close()
	}
	return joinErrors(failures...)
}

// Upgrade starts the new binary with the open listeners and waits until it
// calls Ready, it exits, ReadyTimeout passes, ctx ends or Shutdown is called.
// On success it closes Exit and returns nil; the caller then shuts down,
// which an App endpoint does through ErrUpgraded. On failure the new process
// is killed and this process keeps serving.
//
// Upgrade returns ErrNotReady before Ready or after Shutdown,
// ErrUpgradeInProgress while another call waits, ErrUpgraded after a
// successful one, and ErrUpgradeUnsupported where inheritance is not
// available.
func (u *Upgrader) Upgrade(ctx context.Context) error {
	if !upgradeSupported {
		return ErrUpgradeUnsupported
	}
	u.mu.Lock()
	switch {
	case u.upgraded:
		u.mu.Unlock()
		return ErrUpgraded
	case u.upgrading:
		u.mu.Unlock()
		return ErrUpgradeInProgress
	case !u.ready || u.stopped:
		u.mu.Unlock()
		return ErrNotReady
	}
	fds, keys, err := u.dupListeners()
	if err != nil {
		u.mu.Unlock()
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, u.cfg.ReadyTimeout)
	defer cancel()
	u.upgrading, u.cancel = true, cancel
	u.mu.Unlock()

	u.cfg.Logger.Info("upgrade started", "listeners", len(fds))
	err = u.spawn(ctx, fds, keys)

	u.mu.Lock()
	defer u.mu.Unlock()
	u.upgrading, u.cancel = false, nil
	if err != nil {
		u.cfg.Logger.Error("upgrade failed", "err", err)
		return err
	}
	u.upgraded = true
	close(u.exit)
	u.cfg.Logger.Info("upgrade complete, shutting down")
	return nil
}

// Exit returns a channel that is closed when a new process has taken over.
func (u *Upgrader) Exit() <-chan struct{} { return u.exit }

// Start implements Endpoint. It triggers Upgrade on UpgradeConfig.Signal.
func (u *Upgrader) Start(context.Context) error {
	if u.cfg.Signal == nil {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.signals != nil || u.stopped {
		return nil
	}
	u.signals = make(chan os.Signal, 1)
	signal.Notify(u.signals, u.cfg.Signal)
	go func() {
		for range u.signals {
			u.cfg.Logger.Info("upgrade requested", "signal", u.cfg.Signal.String())
			go u.Upgrade(context.Background()) // logs its own result
		}
	}()
	return nil
}

// Wait implements Endpoint. It returns ErrUpgraded once a new process has
// taken over, or nil after Shutdown.
func (u *Upgrader) Wait() error {
	select {
	case <-u.exit:
		return ErrUpgraded
	case <-u.done:
		return nil
	}
}

// SetReady calls Ready the first time the App reports readiness, and logs a
// failure. An App delivers it once every component has started and, with
// Config.CheckInterval, once the dependency checks pass.
func (u *Upgrader) SetReady(ready bool) {
	if !ready {
		return
	}
	if err := u.Ready(); err != nil {
		u.cfg.Logger.Error("upgrade readiness", "err", err)
	}
}

// Shutdown implements Endpoint. It stops the signal handling, kills a new
// process that is not ready yet, closes unclaimed inherited sockets and
// removes the PID file unless a new process has taken it over. Listeners
// stay open until their servers close them. It does not wait and never
// fails.
func (u *Upgrader) Shutdown(context.Context) error {
	u.mu.Lock()
	if u.stopped {
		u.mu.Unlock()
		return nil
	}
	u.stopped = true
	close(u.done)
	if u.signals != nil {
		signal.Stop(u.signals)
		close(u.signals)
	}
	if u.cancel != nil {
		u.cancel()
	}
	unused, parent, upgraded := u.inherited, u.parent, u.upgraded
	u.inherited, u.parent = nil, nil
	u.mu.Unlock()

	for _, files := range unused {
		for _, f := range files {
			f.Close()
		}
	}
	if parent != nil {
		parent.Close()
	}
	if u.cfg.PIDFile != "" && !upgraded {
		removePIDFile(u.cfg.PIDFile)
	}
	return nil
}

// upgradeListener tracks a listener so that Upgrade passes it on while it is
// open.
type upgradeListener struct {
	net.Listener
	u         *Upgrader
	key       listenKey
	keepAlive bool // apply UpgradeConfig.Listen's keep-alive settings on Accept
}

func (l *upgradeListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil && l.keepAlive {
		// A connection without keep-alive is still usable.
		_ = l.u.cfg.Listen.applyKeepAlive(c)
	}
	return c, err
}

func (l *upgradeListener) Close() error {
	l.u.mu.Lock()
	delete(l.u.listeners, l)
	upgraded := l.u.upgraded
	l.u.mu.Unlock()
	if ul, ok := l.Listener.(*net.UnixListener); ok && upgraded {
		// The new process serves on the socket file; keep it.
		ul.SetUnlinkOnClose(false)
	}
	return l.Listener.Close()
}

// writePIDFile replaces path atomically with the process ID.
func writePIDFile(path string) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return fmt.Errorf("srv: write PID file: %w", err)
	}
	_, err = tmp.WriteString(strconv.Itoa(os.Getpid()) + "\n")
	err = errors.Join(err, tmp.Chmod(0o644), tmp.Close())
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		os.Remove(tmp.Name())
		return fmt.Errorf("srv: write PID file: %w", err)
	}
	return nil
}

// removePIDFile removes path if it still holds this process's ID.
func removePIDFile(path string) {
	data, err := os.ReadFile(path)
	if err == nil && string(data) == strconv.Itoa(os.Getpid())+"\n" {
		os.Remove(path)
	}
}
