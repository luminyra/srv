package srv

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/conc"
)

func TestStartContextOutlivesTheStep(t *testing.T) {
	for _, limit := range []time.Duration{0, time.Second} {
		synctest.Test(t, func(t *testing.T) {
			app := testApp(Config{StartTimeout: limit})
			var consumed atomic.Int32
			consumerDone := make(chan error, 1)
			var stopping atomic.Bool
			app.Add(
				Hook("consumer", func(ctx context.Context) error {
					go func() {
						for {
							select {
							case <-ctx.Done():
								consumerDone <- context.Cause(ctx)
								return
							case <-time.After(100 * time.Millisecond):
								consumed.Add(1)
							}
						}
					}()
					return nil
				}, func(context.Context) error {
					stopping.Store(true)
					return nil
				}),
			)
			done := backgroundRun(t, app)
			time.Sleep(5 * time.Second)
			synctest.Wait()
			select {
			case err := <-consumerDone:
				t.Fatalf("StartTimeout %s: the consumer stopped while the app ran: %v", limit, err)
			default:
			}
			if consumed.Load() < 40 {
				t.Fatalf("StartTimeout %s: consumed %d times", limit, consumed.Load())
			}
			app.Stop()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := <-consumerDone; !errors.Is(err, context.Canceled) || !stopping.Load() {
				t.Fatalf("StartTimeout %s: consumer ended with %v, hook stopped: %v", limit, err, stopping.Load())
			}
		})
	}
}

func TestFailedTimedStartCancelsItsContextOnRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{StartTimeout: time.Second})
		fail := errors.New("bad config")
		background := make(chan error, 1)
		app.Add(Hook("consumer", func(ctx context.Context) error {
			go func() {
				<-ctx.Done()
				background <- ctx.Err()
			}()
			return fail
		}, nil))
		requireError(t, app.Run(t.Context()), "consumer", PhaseStart, fail)
		if err := <-background; !errors.Is(err, context.Canceled) {
			t.Fatalf("background context: %v", err)
		}
	})
}

func isPanic(err error) bool {
	_, ok := errors.AsType[*conc.Panic](err)
	return ok
}

func requirePanic(t *testing.T, err error, name string, phase Phase, value string) {
	t.Helper()
	for _, failure := range errorLeaves(err) {
		if e, ok := errors.AsType[*Error](failure); ok && e.Component == name && e.Phase == phase &&
			strings.Contains(e.Err.Error(), "conc: task panicked: "+value) && isPanic(e.Err) {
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
		app := mustNew(Config{Logger: slog.New(slog.NewTextHandler(&log, nil))})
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

func TestCallBoundedKeepsTheResult(t *testing.T) {
	fail := errors.New("flush failed")
	if err := callBounded(t.Context(), func() error { return fail }); err != fail {
		t.Fatalf("callBounded = %v", err)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := callBounded(ctx, func() error {
			time.Sleep(2 * time.Second)
			return nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("callBounded = %v", err)
		}
		time.Sleep(time.Second) // let the abandoned call return
	})
}

func TestRunWaitsForLateStartRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{StartTimeout: time.Second})
		lateErr := errors.New("late release failed")
		released := false
		slow := fakeServer()
		slow.start = func(ctx context.Context) error {
			<-ctx.Done()
			time.Sleep(500 * time.Millisecond) // succeeds after the limit
			return nil
		}
		slow.shutdown = func(context.Context) error {
			time.Sleep(100 * time.Millisecond)
			released = true
			return lateErr
		}
		app.Add(
			Cleanup("store", func(context.Context) error {
				time.Sleep(time.Second) // rollback is still running when the late start succeeds
				return nil
			}),
			Serve("slow", slow),
		)
		err := app.Run(t.Context())
		requireError(t, err, "slow", PhaseStart, context.DeadlineExceeded)
		requireError(t, err, "slow", PhaseShutdown, lateErr)
		if !released {
			t.Fatal("Run returned before the late release finished")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{StartTimeout: time.Second, ShutdownTimeout: 2 * time.Second})
		release := make(chan struct{})
		slow := fakeServer()
		slow.start = func(ctx context.Context) error {
			<-ctx.Done()
			time.Sleep(500 * time.Millisecond)
			return nil
		}
		slow.shutdown = func(context.Context) error {
			<-release
			return nil
		}
		app.Add(
			Cleanup("store", func(context.Context) error { time.Sleep(time.Second); return nil }),
			Serve("slow", slow),
		)
		err := app.Run(t.Context())
		close(release)
		requireError(t, err, "slow", PhaseShutdown, context.DeadlineExceeded)
	})
}

func TestStoppedEventListsStageMembers(t *testing.T) {
	var stopped []Event
	app := testApp(Config{OnEvent: func(e Event) {
		if e.Kind == EventStopped {
			stopped = append(stopped, e)
		}
	}})
	app.Add(Cleanup("db", func(context.Context) error { return nil }), Together(
		Cleanup("grpc", func(context.Context) error { return nil }),
		Cleanup("gateway, v2", func(context.Context) error { return nil }),
	))
	app.Stop()
	if err := app.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(stopped) != 2 || !slices.Equal(stopped[0].Components, []string{"grpc", "gateway, v2"}) ||
		stopped[0].Component != "grpc, gateway, v2" || !slices.Equal(stopped[1].Components, []string{"db"}) {
		t.Fatalf("stopped events = %+v", stopped)
	}
}

func TestCheckPanicAfterEveryWaiterLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		var failed atomic.Int32
		app := mustNew(Config{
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
		if check, ok := errors.AsType[*CheckError](err); !ok || check.Name != "db" || !strings.Contains(err.Error(), "conc: task panicked: driver bug") || !isPanic(err) {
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
