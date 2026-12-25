//go:build unix

package srv_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/srv"
)

// notifySocket stands in for systemd's. Its path must be short, which that
// of t.TempDir is not everywhere.
func notifySocket(t *testing.T) *net.UnixConn {
	t.Helper()
	dir, err := os.MkdirTemp("", "srv")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	addr := &net.UnixAddr{Name: filepath.Join(dir, "notify"), Net: "unixgram"}
	conn, err := net.ListenUnixgram("unixgram", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	t.Setenv("NOTIFY_SOCKET", addr.Name)
	return conn
}

func received(t *testing.T, conn *net.UnixConn, wait time.Duration) string {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(wait)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, err := conn.Read(buf)
	if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	return string(buf[:n])
}

func TestNotifyReady(t *testing.T) {
	conn := notifySocket(t)
	app, err := srv.New(srv.Config{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	starting, proceed := make(chan struct{}), make(chan struct{})
	app.Add(srv.Hook("migrations", func(context.Context) error {
		close(starting)
		<-proceed
		return nil
	}, nil))
	done := make(chan error, 1)
	go func() { done <- app.Run(t.Context()) }()

	<-starting
	if got := received(t, conn, 50*time.Millisecond); got != "" {
		t.Errorf("systemd was told %q during startup", got)
	}
	close(proceed)
	if got := received(t, conn, 5*time.Second); got != "READY=1" {
		t.Errorf("systemd was told %q once ready", got)
	}
	app.Stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

func TestNotifyNotReady(t *testing.T) {
	conn := notifySocket(t)
	app, err := srv.New(srv.Config{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	app.Add(srv.Hook("database", func(context.Context) error { return errors.New("down") }, nil))
	if err := app.Run(t.Context()); err == nil {
		t.Error("Run succeeded")
	}
	if got := received(t, conn, 50*time.Millisecond); got != "" {
		t.Errorf("systemd was told %q after a failed start", got)
	}
}

// A service that cannot reach systemd serves on; systemd decides its fate.
func TestNotifyFailure(t *testing.T) {
	t.Setenv("NOTIFY_SOCKET", filepath.Join(t.TempDir(), "gone"))
	var log bytes.Buffer
	app, err := srv.New(srv.Config{
		Logger: slog.New(slog.NewTextHandler(&log, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	app.Add(srv.Worker("stop", func(ctx context.Context) error {
		for !app.Ready() {
			time.Sleep(time.Millisecond)
		}
		app.Stop()
		<-ctx.Done()
		return nil
	}))
	if err := app.Run(t.Context()); err != nil {
		t.Error(err)
	}
	if !strings.Contains(log.String(), "notify systemd") {
		t.Errorf("log: %s", &log)
	}
}
