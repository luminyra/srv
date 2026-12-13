package srv

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func requirePanic(t *testing.T, err error, name string, phase Phase, value string) {
	t.Helper()
	for _, failure := range errorLeaves(err) {
		if e, ok := errors.AsType[*Error](failure); ok && e.Component == name && e.Phase == phase &&
			strings.Contains(e.Err.Error(), "panic: "+value) {
			return
		}
	}
	t.Fatalf("got %v, want a %s %q panic %q", err, phase, name, value)
}

func TestStartPanicRollsBack(t *testing.T) {
	for _, limit := range []time.Duration{0, time.Second} {
		synctest.Test(t, func(t *testing.T) {
			app := testApp(Config{StartTimeout: limit})
			cleaned := false
			app.Add(
				Cleanup("store", func(context.Context) error { cleaned = true; return nil }),
				Hook("broken", func(context.Context) error { panic("nil config") }, nil),
			)
			requirePanic(t, app.Run(t.Context()), "broken", PhaseStart, "nil config")
			if !cleaned {
				t.Fatal("rollback skipped the earlier stage")
			}
		})
	}
}

func TestShutdownAndClosePanicsDoNotSkipLaterStages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{})
		var order []string
		app.Add(
			Cleanup("store", func(context.Context) error { order = append(order, "store"); return nil }),
			Drain("gateway", closableDrain{
				shutdownFunc: func(context.Context) error { panic("close of closed channel") },
				force:        func() error { panic("double close") },
			}),
			Cleanup("cache", func(context.Context) error { panic("nil map") }),
		)
		app.Stop()
		err := app.Run(t.Context())
		requirePanic(t, err, "cache", PhaseShutdown, "nil map")
		requirePanic(t, err, "gateway", PhaseShutdown, "close of closed channel")
		requirePanic(t, err, "gateway", PhaseClose, "double close")
		requireOrder(t, order, []string{"store"})
	})
}

func TestWorkerAndWaitPanicsStopTheApp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{})
		cleaned := false
		app.Add(
			Cleanup("store", func(context.Context) error { cleaned = true; return nil }),
			Worker("orders", func(context.Context) error { panic("bad message") }),
		)
		requirePanic(t, app.Run(t.Context()), "orders", PhaseRun, "bad message")
		if !cleaned {
			t.Fatal("shutdown skipped the earlier stage")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{})
		app.Add(Serve("http", panickyWait{fakeServer()}))
		requirePanic(t, app.Run(t.Context()), "http", PhaseRun, "wait failed")
	})
}

type panickyWait struct{ *fakeEndpoint }

func (panickyWait) Wait() error { panic("wait failed") }

func TestSetReadyPanicIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		app := New(Config{Logger: slog.New(slog.NewTextHandler(&log, nil))})
		endpoint := fakeServer()
		endpoint.readiness = func(ready bool) {
			if !ready {
				panic("readiness flag")
			}
		}
		app.Add(Serve("http", endpoint))
		done := backgroundRun(t, app)
		synctest.Wait()
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(log.Bytes(), []byte("component SetReady panicked")) || !bytes.Contains(log.Bytes(), []byte("readiness flag")) {
			t.Fatalf("log = %s", log.String())
		}
	})
}

func TestCheckPanicAfterEveryWaiterLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		var failed atomic.Int32
		app := New(Config{
			Logger: slog.New(slog.NewTextHandler(&log, nil)),
			OnEvent: func(e Event) {
				if e.Kind == EventCheckFailed {
					failed.Add(1)
					panic("observer failed")
				}
			},
		})
		release := make(chan struct{})
		app.Check("db", func(context.Context) error {
			<-release
			panic("driver bug")
		})
		app.Add(Serve("http", fakeServer()))
		done := backgroundRun(t, app)
		synctest.Wait()

		// The probe client disconnects while the check runs, so nobody waits
		// for the flight when the check panics.
		probe, cancel := context.WithCancel(t.Context())
		probed := make(chan error, 1)
		go func() { probed <- app.Probe(probe) }()
		synctest.Wait()
		cancel()
		if err := <-probed; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled probe = %v", err)
		}
		close(release)
		synctest.Wait()
		if failed.Load() != 1 {
			t.Fatalf("check_failed events = %d, want 1", failed.Load())
		}

		// The process is still alive and later probes report the panic.
		err := app.Probe(t.Context())
		if check, ok := errors.AsType[*CheckError](err); !ok || check.Name != "db" || !strings.Contains(err.Error(), "panic: driver bug") {
			t.Fatalf("probe after orphaned panic = %v", err)
		}
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(log.Bytes(), []byte("observer failed")) {
			t.Fatal("callback panic missing from log")
		}
	})
}
