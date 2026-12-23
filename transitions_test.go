package srv

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func startupStatus(app *App) int {
	rec := httptest.NewRecorder()
	app.StartedHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/startz", nil))
	return rec.Code
}

func TestWorkerStopsInItsStage(t *testing.T) {
	for _, cleanupErr := range []error{nil, errors.New("flush failed")} {
		synctest.Test(t, func(t *testing.T) {
			app := testApp(Config{StartTimeout: time.Second, DrainDelay: time.Second})
			exited := make(chan struct{})
			app.Add(Worker("background", func(ctx context.Context) error {
				defer close(exited)
				<-ctx.Done()
				if cleanupErr != nil {
					return cleanupErr
				}
				return ctx.Err()
			}))
			done := backgroundRun(t, app)
			synctest.Wait()
			app.Stop()
			synctest.Wait()
			select {
			case <-exited:
				t.Fatal("worker exited before its shutdown stage")
			default:
			}
			if err := <-done; cleanupErr == nil {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				requireError(t, err, "background", PhaseShutdown, cleanupErr)
			}
		})
	}
	assertPanic(t, func() { Worker("background", nil) })
}

func TestWorkerStartsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := Worker("background", func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		if err := w.start(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := w.start(t.Context()); err == nil || !strings.Contains(err.Error(), "already started") {
			t.Fatalf("second start: %v", err)
		}
		if err := w.shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestWorkerExitsBeforeShutdown(t *testing.T) {
	for _, cause := range []error{nil, context.Canceled, errors.New("fetch failed")} {
		app := testApp(Config{})
		app.Add(Worker("orders", func(context.Context) error { return cause }))
		err := app.Run(t.Context())
		if cause == nil {
			cause = ErrExited
		}
		requireError(t, err, "orders", PhaseRun, cause)
		if strings.Count(err.Error(), cause.Error()) != 1 {
			t.Fatalf("worker failure reported more than once: %v", err)
		}
	}
}

func TestWorkerShutdownTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{ShutdownTimeout: 3 * time.Second})
		release := make(chan struct{})
		cleaned := false
		app.Add(
			Cleanup("store", func(context.Context) error { cleaned = true; return nil }),
			Worker("orders", func(ctx context.Context) error {
				<-ctx.Done()
				<-release
				return ctx.Err()
			}),
		)
		done := backgroundRun(t, app)
		synctest.Wait()
		app.Stop()
		err := <-done
		close(release)
		requireError(t, err, "orders", PhaseShutdown, context.DeadlineExceeded)
		if !cleaned {
			t.Fatal("later stage did not run")
		}
	})
}

func TestStartTimeoutAndLateRollback(t *testing.T) {
	for _, ignoresCancel := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			app := testApp(Config{StartTimeout: 2 * time.Second})
			release := make(chan struct{})
			stopped := make(chan struct{})
			slow := fakeServer()
			slow.start = func(ctx context.Context) error {
				<-ctx.Done()
				if !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
					t.Errorf("start context: %v", context.Cause(ctx))
				}
				if ignoresCancel {
					<-release
					return nil
				}
				return errors.New("startup interrupted")
			}
			slow.shutdown = func(context.Context) error { close(stopped); slow.finish(); return nil }
			first := fakeServer()
			app.Add(Serve("first", first), Serve("slow", slow))
			begin := time.Now()
			requireError(t, app.Run(t.Context()), "slow", PhaseStart, context.DeadlineExceeded)
			if elapsed := time.Since(begin); elapsed != 2*time.Second {
				t.Fatalf("start took %s", elapsed)
			}
			<-first.exit
			if startupStatus(app) != 503 {
				t.Fatal("failed start passed the startup probe")
			}
			close(release)
			if ignoresCancel {
				<-stopped
			}
		})
	}
}

func TestStartupProbeAndLifecycleEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		var events []Event
		fail := errors.New("offline")
		app := mustNew(Config{
			Logger:       slog.New(slog.NewTextHandler(&log, nil)),
			StartTimeout: 5 * time.Second,
			DrainDelay:   time.Second,
			OnEvent: func(e Event) {
				events = append(events, e)
				if e.Kind == EventReady {
					panic("observer failed")
				}
			},
		})
		app.Add(Together(Hook("seed", func(context.Context) error {
			time.Sleep(time.Second)
			return nil
		}, nil), Hook("cache", nil, func(context.Context) error {
			time.Sleep(time.Second)
			return fail
		})))
		app.Check("database", func(context.Context) error { return fail })
		done := backgroundRun(t, app)
		synctest.Wait()
		if code := startupStatus(app); code != 503 {
			t.Fatalf("startup probe during seed: %d", code)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if code := startupStatus(app); code != 200 {
			t.Fatalf("startup probe after seed: %d", code)
		}
		if err := app.Probe(t.Context()); !errors.Is(err, fail) {
			t.Fatal(err)
		}
		app.Stop()
		synctest.Wait()
		if code := startupStatus(app); code != 200 {
			t.Fatalf("startup probe during drain: %d", code)
		}
		err := <-done
		if !errors.Is(err, fail) || startupStatus(app) != 200 {
			t.Fatalf("stopped with %v, probe %d", err, startupStatus(app))
		}
		var kinds []EventKind
		for _, e := range events {
			kinds = append(kinds, e.Kind)
		}
		if !slices.Equal(kinds, []EventKind{EventStarted, EventStarted, EventReady, EventCheckFailed, EventStopping, EventStopped, EventDone}) ||
			events[0].Component != "seed" || events[0].Duration != time.Second ||
			events[3].Component != "database" || events[3].Err != fail ||
			events[5].Component != "seed, cache" || events[5].Duration != time.Second ||
			!errors.Is(events[5].Err, fail) || events[6].Err != err {
			t.Fatalf("unexpected events: %+v", events)
		}
		if !bytes.Contains(log.Bytes(), []byte("observer failed")) {
			t.Fatal("callback panic missing from log")
		}
	})
}

func TestWorkerFinishedDuringShutdown(t *testing.T) {
	failure := errors.New("flush failed")
	w := Worker("flush", func(context.Context) error { return failure })
	ctx := t.Context()
	if err := w.start(ctx); err != nil {
		t.Fatal(err)
	}
	_ = w.wait()
	if err := w.shutdown(ctx); !errors.Is(err, failure) {
		t.Fatal(err)
	}
}

func TestConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		cfg Config
		ok  bool
	}{
		{Config{}, true}, {Config{DrainDelay: time.Second, WithdrawTimeout: time.Second, ShutdownTimeout: 2 * time.Second}, false}, {Config{DrainDelay: time.Duration(1<<63 - 1), WithdrawTimeout: time.Second}, false}, {Config{WithdrawTimeout: -1}, false},
		{Config{DrainDelay: -1}, false}, {Config{ShutdownTimeout: -1}, false}, {Config{StartTimeout: -1}, false},
		{Config{StageReserve: -1}, false}, {Config{CheckTimeout: -1}, false}, {Config{CheckInterval: -1}, false},
	} {
		v, ok := any(tc.cfg).(interface{ Validate() error })
		if !ok || (v.Validate() == nil) != tc.ok {
			t.Errorf("invalid validation for %v", tc.cfg)
		}
		// New refuses what Validate refuses, with the same error.
		app, err := New(tc.cfg)
		if (err == nil) != tc.ok || (app == nil) == tc.ok {
			t.Errorf("New(%v) = %v, %v", tc.cfg, app, err)
		}
		if !tc.ok && err.Error() != tc.cfg.Validate().Error() {
			t.Errorf("New(%v) error = %v, want the Validate error", tc.cfg, err)
		}
	}
}
