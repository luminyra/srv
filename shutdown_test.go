package srv

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type contextKey struct{}

func TestShutdownTimeoutAndBlockedClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{
			DrainDelay:      time.Second,
			ShutdownTimeout: 11 * time.Second,
			StageReserve:    2 * time.Second,
		})
		releaseClose := make(chan struct{})
		server := fakeServer()
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), contextKey{}, "keep"))
		defer cancel()
		times := make(chan time.Time, 3)
		server.shutdown = func(ctx context.Context) error {
			times <- time.Now()
			if ctx.Err() != nil || ctx.Value(contextKey{}) != "keep" {
				t.Error("shutdown context lost its values or inherited runtime cancellation")
			}
			<-ctx.Done()
			return ctx.Err()
		}
		server.force = func() error {
			times <- time.Now()
			<-releaseClose
			server.finish()
			return nil
		}
		app.Add(Cleanup("shared", func(ctx context.Context) error {
			times <- time.Now()
			deadline, _ := ctx.Deadline()
			if got := deadline.Sub(time.Now()); got != 2*time.Second {
				t.Errorf("cleanup budget = %s, want 2s", got)
			}
			<-ctx.Done()
			return ctx.Err()
		}), Serve("http", server))
		done := make(chan error, 1)
		go func() { done <- app.Run(ctx) }()
		synctest.Wait()
		start := time.Now()
		cancel()
		err := <-done
		close(releaseClose)
		requireError(t, err, "http", PhaseShutdown, context.DeadlineExceeded)
		requireError(t, err, "http", PhaseClose, context.DeadlineExceeded)
		requireError(t, err, "shared", PhaseShutdown, context.DeadlineExceeded)
		if len(times) != 3 {
			t.Fatalf("got %d shutdown events, want 3", len(times))
		}
		shutdownStart, closeStart, cleanupStart := <-times, <-times, <-times
		if shutdownStart.Sub(start) != time.Second || closeStart.Sub(start) != 7*time.Second ||
			cleanupStart.Sub(start) != 9*time.Second || time.Since(start) != 11*time.Second {
			t.Fatalf("shutdown=%s close=%s cleanup=%s total=%s",
				shutdownStart.Sub(start), closeStart.Sub(start), cleanupStart.Sub(start), time.Since(start))
		}
	})
}

func TestShutdownShrinksReservesAndPassesUnusedTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{ShutdownTimeout: 2 * time.Second, StageReserve: time.Second})
		budgets := make(chan time.Duration, 4)
		step := func(wait bool) func(context.Context) error {
			return func(ctx context.Context) error {
				end, _ := ctx.Deadline()
				budgets <- end.Sub(time.Now())
				if wait {
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}
		}
		app.Add(Cleanup("a", step(true)), Cleanup("b", step(true)),
			Cleanup("c", step(true)), Cleanup("d", step(false)))
		done := backgroundRun(t, app)
		synctest.Wait()
		start := time.Now()
		app.Stop()
		err := <-done
		for _, name := range []string{"a", "b", "c"} {
			requireError(t, err, name, PhaseShutdown, context.DeadlineExceeded)
		}
		if got := time.Since(start); got != 2*time.Second {
			t.Fatalf("total time = %s, want 2s", got)
		}
		want := []time.Duration{500 * time.Millisecond, 666666668 * time.Nanosecond, 666666666 * time.Nanosecond, 666666666 * time.Nanosecond}
		if len(budgets) != len(want) {
			t.Fatalf("got %d stages, want %d", len(budgets), len(want))
		}
		for i, budget := range want {
			if got := <-budgets; got != budget {
				t.Errorf("stage %d budget = %s, want %s", i, got, budget)
			}
		}
	})
}

type shutdownFunc func(context.Context) error

func (fn shutdownFunc) Shutdown(ctx context.Context) error { return fn(ctx) }

type closableDrain struct {
	shutdownFunc
	force func() error
}

func (d closableDrain) Close() error { return d.force() }

func TestDrainForceErrorAndParallelSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{ShutdownTimeout: 2 * time.Second, StageReserve: time.Second})
		closeErr := errors.New("force failed")
		releaseShutdown := make(chan struct{})
		var finished bool
		hung := closableDrain{
			shutdownFunc: func(context.Context) error {
				<-releaseShutdown
				return nil
			},
			force: func() error { return closeErr },
		}
		app.Add(Together(Drain("hung", hung), Drain("healthy", shutdownFunc(func(context.Context) error {
			finished = true
			return nil
		}))))
		done := backgroundRun(t, app)
		synctest.Wait()
		app.Stop()
		err := <-done
		close(releaseShutdown)
		requireError(t, err, "hung", PhaseShutdown, context.DeadlineExceeded)
		requireError(t, err, "hung", PhaseClose, closeErr)
		if !finished {
			t.Error("healthy member was aborted")
		}
	})
}

func TestFailedShutdownForcesClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{})
		shutdownErr := errors.New("shutdown failed")
		server := fakeServer()
		server.shutdown = func(context.Context) error { return shutdownErr }
		app.Add(Serve("endpoint", server))
		done := backgroundRun(t, app)
		synctest.Wait()
		app.Stop()
		err := <-done
		requireError(t, err, "endpoint", PhaseShutdown, shutdownErr)
		if leaves := errorLeaves(err); len(leaves) != 1 {
			t.Fatalf("Close did not stop the endpoint: %v", err)
		}
	})
}

func TestWaitIsBoundedAfterShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{ShutdownTimeout: 2 * time.Second, StageReserve: time.Second})
		server := fakeServer()
		server.shutdown = func(context.Context) error { return nil }
		server.force = func() error {
			t.Error("Close called after successful Shutdown")
			return nil
		}
		app.Add(Serve("wait", server))
		done := backgroundRun(t, app)
		synctest.Wait()
		start := time.Now()
		app.Stop()
		err := <-done
		server.finish()
		requireError(t, err, "wait", PhaseShutdown, context.DeadlineExceeded)
		if got := time.Since(start); got != 2*time.Second {
			t.Fatalf("time waiting for endpoint = %s, want 2s", got)
		}
	})
}

func TestDrainDelayStaysWithinBudget(t *testing.T) {
	if _, err := New(Config{DrainDelay: time.Minute, ShutdownTimeout: time.Second}); err == nil {
		t.Fatal("New accepted a drain delay longer than the shutdown budget")
	}
	synctest.Test(t, func(t *testing.T) {
		// The drain delay leaves the last stage too little time: it fails
		// when the budget ends instead of extending shutdown.
		app := testApp(Config{DrainDelay: 900 * time.Millisecond, ShutdownTimeout: time.Second})
		app.Add(Cleanup("shared", func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}))
		done := backgroundRun(t, app)
		synctest.Wait()
		start := time.Now()
		app.Stop()
		requireError(t, <-done, "shared", PhaseShutdown, context.DeadlineExceeded)
		if got := time.Since(start); got != time.Second {
			t.Fatalf("total time = %s, want 1s", got)
		}
	})
}

func TestForcedEndpointWaitsBeforeSharedCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{ShutdownTimeout: 3 * time.Second, StageReserve: time.Second})
		server := fakeServer()
		server.shutdown = func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}
		server.force = func() error {
			go func() {
				time.Sleep(250 * time.Millisecond)
				server.finish()
			}()
			return nil
		}
		cleaned := make(chan struct{}, 1)
		app.Add(Cleanup("shared", func(context.Context) error {
			select {
			case <-server.exit:
			default:
				t.Error("shared cleanup began while the endpoint was running")
			}
			cleaned <- struct{}{}
			return nil
		}), Serve("endpoint", server))
		done := backgroundRun(t, app)
		synctest.Wait()
		start := time.Now()
		app.Stop()
		err := <-done
		requireError(t, err, "endpoint", PhaseShutdown, context.DeadlineExceeded)
		if len(errorLeaves(err)) != 1 || len(cleaned) != 1 || time.Since(start) != 1250*time.Millisecond {
			t.Fatalf("err=%v cleanup count=%d shutdown time=%s", err, len(cleaned), time.Since(start))
		}
	})
}
