//go:build unix

package srv

import (
	"context"
	"errors"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"
)

func sockopt(t *testing.T, conn syscall.Conn, opt int) int {
	t.Helper()
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var value int
	var optErr error
	if err := raw.Control(func(fd uintptr) {
		value, optErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, opt)
	}); err != nil {
		t.Fatal(err)
	}
	if optErr != nil {
		t.Fatal(optErr)
	}
	return value
}

func TestListenConfigReusePort(t *testing.T) {
	lc := ListenConfig{ReusePort: true}
	first, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if sockopt(t, first.(*net.TCPListener), soReusePort) == 0 {
		t.Fatal("SO_REUSEPORT is not set")
	}
	second, err := lc.Listen(t.Context(), "tcp", first.Addr().String())
	if err != nil {
		t.Fatalf("second listener with SO_REUSEPORT: %v", err)
	}
	second.Close()
	if ln, err := (ListenConfig{}).Listen(t.Context(), "tcp", first.Addr().String()); err == nil {
		ln.Close()
		t.Fatal("listener without SO_REUSEPORT shared the address")
	}
}

func TestListenConfigReuseAddrPacket(t *testing.T) {
	conn, err := ListenConfig{ReuseAddr: true}.ListenPacket(t.Context(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if sockopt(t, conn.(*net.UDPConn), syscall.SO_REUSEADDR) == 0 {
		t.Fatal("SO_REUSEADDR is not set")
	}
}

func TestListenConfigControl(t *testing.T) {
	var called string
	lc := ListenConfig{ReuseAddr: true, Control: func(network, address string, _ syscall.RawConn) error {
		called = network + " " + address
		return nil
	}}
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
	if called != "tcp4 127.0.0.1:0" {
		t.Fatalf("Control called with %q", called)
	}

	refused := errors.New("refused")
	lc.Control = func(string, string, syscall.RawConn) error { return refused }
	if _, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0"); !errors.Is(err, refused) {
		t.Fatalf("Listen error = %v, want the Control error", err)
	}
}

type failingRawConn struct{ syscall.RawConn }

func (failingRawConn) Control(func(uintptr)) error { return errors.New("no descriptor") }

func TestListenConfigControlFailures(t *testing.T) {
	if err := (ListenConfig{ReusePort: true}).control("tcp", "x", failingRawConn{}); err == nil || err.Error() != "no descriptor" {
		t.Fatalf("control error = %v", err)
	}
	// Setting an option on a descriptor that is not a socket fails.
	if err := setReuse(^uintptr(0), true, false); err == nil {
		t.Fatal("SO_REUSEADDR on an invalid descriptor succeeded")
	}
	if err := setReuse(^uintptr(0), false, true); err == nil {
		t.Fatal("SO_REUSEPORT on an invalid descriptor succeeded")
	}
	if err := (ListenConfig{ReuseAddr: true}).control("tcp", "x", badRawConn{}); err == nil {
		t.Fatal("control on an invalid descriptor succeeded")
	}
}

type badRawConn struct{ syscall.RawConn }

func (badRawConn) Control(f func(uintptr)) error { f(^uintptr(0)); return nil }

func TestApplyKeepAlive(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, tc := range []struct {
		name   string
		cfg    ListenConfig
		custom bool
	}{
		{"default", ListenConfig{}, false},
		{"period", ListenConfig{KeepAlive: time.Minute}, true},
		{"disabled", ListenConfig{KeepAlive: -1}, true},
		{"config", ListenConfig{KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: time.Minute, Interval: 10 * time.Second, Count: 3}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.customKeepAlive(); got != tc.custom {
				t.Fatalf("customKeepAlive = %v, want %v", got, tc.custom)
			}
			if !tc.custom {
				return
			}
			if err := tc.cfg.applyKeepAlive(client); err != nil {
				t.Fatal(err)
			}
			want := 1
			if tc.cfg.KeepAlive < 0 {
				want = 0
			}
			if got := sockopt(t, client.(*net.TCPConn), syscall.SO_KEEPALIVE); (got != 0) != (want != 0) {
				t.Fatalf("SO_KEEPALIVE = %d, want %d", got, want)
			}
		})
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if err := (ListenConfig{KeepAlive: time.Second}).applyKeepAlive(a); err != nil {
		t.Fatalf("applyKeepAlive on a pipe: %v", err)
	}
	client.Close()
	if err := (ListenConfig{KeepAlive: time.Second}).applyKeepAlive(client); err == nil {
		t.Fatal("applyKeepAlive on a closed connection succeeded")
	}
}

func TestHTTPBindReusePort(t *testing.T) {
	first := HTTP("127.0.0.1:0", &http.Server{}).Bind(ListenConfig{ReusePort: true})
	if err := first.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second := HTTP(first.Addr().String(), &http.Server{}).Bind(ListenConfig{ReusePort: true})
	if err := second.Start(t.Context()); err != nil {
		t.Fatalf("second server on the same port: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := second.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
