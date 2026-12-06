package srv

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func probe(handler http.Handler) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	return w
}

func TestReadinessAndLiveness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{CheckTimeout: 2 * time.Second, DrainDelay: 5 * time.Second})
		if err := app.Probe(t.Context()); !errors.Is(err, ErrNotReady) {
			t.Fatalf("before startup: %v", err)
		}
		if w := probe(app.ReadyHandler()); w.Code != http.StatusServiceUnavailable {
			t.Fatalf("before startup: status=%d", w.Code)
		}
		if w := probe(app.ReadyHandler()); w.Body.String() != "not ready\n" {
			t.Fatalf("before startup: body=%q", w.Body)
		}

		secret := errors.New("private dependency details")
		started := make(chan string, 4)
		app.Check("database", func(context.Context) error {
			started <- "database"
			return secret
		})
		app.Check("cache", func(ctx context.Context) error {
			started <- "cache"
			<-ctx.Done()
			return ctx.Err()
		})
		app.Check("healthy", func(context.Context) error { return nil })
		done := backgroundRun(t, app)
		synctest.Wait()
		if !app.Ready() {
			t.Fatal("app is not ready after startup")
		}
		result := make(chan error, 1)
		start := time.Now()
		go func() { result <- app.Probe(t.Context()) }()
		synctest.Wait()
		if len(started) != 2 {
			t.Fatalf("checks were not started concurrently: %d started", len(started))
		}
		err := <-result
		if !errors.Is(err, secret) || !errors.Is(err, context.DeadlineExceeded) ||
			!strings.Contains(err.Error(), "database") || !strings.Contains(err.Error(), "cache") {
			t.Fatalf("unexpected readiness error: %v", err)
		}
		if failure, ok := errors.AsType[*CheckError](err); !ok || failure.Name != "database" || failure.Err != secret {
			t.Fatalf("first check error = %#v", failure)
		}
		if time.Since(start) != 2*time.Second {
			t.Fatalf("readiness took %s, want 2s", time.Since(start))
		}
		if w := probe(app.ReadyHandler()); w.Code != http.StatusServiceUnavailable ||
			strings.TrimSpace(w.Body.String()) != "database\ncache" {
			t.Fatalf("failure probe: status=%d body=%q", w.Code, w.Body)
		}
		if !app.Ready() {
			t.Fatal("dependency failure changed lifecycle readiness")
		}

		app.Stop()
		synctest.Wait()
		if w := probe(LiveHandler()); w.Code != http.StatusOK {
			t.Fatalf("liveness during shutdown: status=%d", w.Code)
		}
		if w := probe(app.ReadyHandler()); w.Code != http.StatusServiceUnavailable {
			t.Fatalf("readiness during shutdown: status=%d", w.Code)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestPeriodicChecksSetEndpointReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{CheckInterval: time.Second, CheckTimeout: time.Second})
		server := fakeServer()
		states := make(chan bool, 4)
		server.readiness = func(ready bool) { states <- ready }
		checks := 0
		app.Check("dependency", func(ctx context.Context) error {
			checks++
			switch checks {
			case 1:
				return errors.New("temporary dependency failure")
			case 2:
				return nil
			default:
				<-ctx.Done()
				return ctx.Err()
			}
		})
		app.Add(Serve("trans-method-set", server))
		done := backgroundRun(t, app)
		// The first check runs before the first publication, so the endpoint
		// never reports ready while its dependency is down.
		if <-states || !app.Ready() {
			t.Fatalf("after initial failure, lifecycle ready=%t", app.Ready())
		}
		if !<-states {
			t.Fatal("endpoint did not become ready after recovery")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if checks != 3 || len(states) != 1 || <-states {
			t.Fatalf("after shutdown, checks=%d", checks)
		}
	})
}

func TestReadinessRechecksLifecycleAfterDependencyCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{})
		release := make(chan struct{})
		app.Check("dependency", func(context.Context) error {
			<-release
			return nil
		})
		done := backgroundRun(t, app)
		synctest.Wait()
		check := make(chan error, 1)
		go func() { check <- app.Probe(t.Context()) }()
		synctest.Wait()
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		close(release)
		if err := <-check; !errors.Is(err, ErrNotReady) {
			t.Fatalf("in-flight readiness during shutdown: %v", err)
		}
	})
}

func TestReadinessDoesNotRestartTimedOutCheckWhileItIsRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{CheckTimeout: time.Second})
		release := make(chan struct{})
		var calls atomic.Int32
		app.Check("dependency", func(context.Context) error {
			if calls.Add(1) == 1 {
				<-release
			}
			return nil
		})
		done := backgroundRun(t, app)
		synctest.Wait()

		start := time.Now()
		for range 3 {
			if err := app.Probe(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("readiness error = %v, want DeadlineExceeded", err)
			}
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Errorf("three probes took %v, want only the first check's one-second budget", elapsed)
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("started %d callbacks while the first was blocked, want 1", got)
		}
		close(release)
		synctest.Wait()
		if err := app.Probe(t.Context()); err != nil || calls.Load() != 2 {
			t.Errorf("next check after completion: calls=%d err=%v", calls.Load(), err)
		}
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestReadinessSharesResultAcrossCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{CheckTimeout: time.Second})
		checkErr := errors.New("dependency unavailable")
		release := make(chan struct{})
		var calls atomic.Int32
		app.Check("dependency", func(ctx context.Context) error {
			calls.Add(1)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return checkErr
			}
		})
		done := backgroundRun(t, app)
		synctest.Wait()
		firstCtx, cancelFirst := context.WithCancel(t.Context())
		defer cancelFirst()
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- app.Probe(firstCtx) }()
		synctest.Wait()
		go func() { second <- app.Probe(t.Context()) }()
		synctest.Wait()

		cancelFirst()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Errorf("canceled caller got %v", err)
		}
		close(release)
		if err := <-second; !errors.Is(err, checkErr) || calls.Load() != 1 {
			t.Errorf("remaining caller: calls=%d err=%v", calls.Load(), err)
		}
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestReadinessWaitersShareTheFirstDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = time.Second
		app := testApp(Config{CheckTimeout: timeout})
		release := make(chan struct{})
		defer close(release)
		var calls atomic.Int32
		app.Check("dependency", func(context.Context) error {
			calls.Add(1)
			<-release
			return nil
		})
		done := backgroundRun(t, app)
		synctest.Wait()

		type probeResult struct {
			err     error
			elapsed time.Duration
		}
		start := time.Now()
		probe := func() <-chan probeResult {
			result := make(chan probeResult, 1)
			go func() {
				err := app.Probe(t.Context())
				result <- probeResult{err: err, elapsed: time.Since(start)}
			}()
			return result
		}
		first := probe()
		synctest.Wait()
		time.Sleep(3 * timeout / 4)
		late := probe()
		for _, pending := range []<-chan probeResult{first, late} {
			got := <-pending
			if !errors.Is(got.err, context.DeadlineExceeded) || got.elapsed != timeout {
				t.Errorf("probe finished after %v with %v, want %v with DeadlineExceeded",
					got.elapsed, got.err, timeout)
			}
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("callback started %d times, want 1", got)
		}
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestReadinessCheckOutlivesAllWaitersUntilAppStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{CheckTimeout: time.Minute})
		started := make(chan struct{})
		ended := make(chan error, 1)
		app.Check("dependency", func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			ended <- ctx.Err()
			return ctx.Err()
		})
		done := backgroundRun(t, app)
		synctest.Wait()

		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		probe := make(chan error, 1)
		go func() { probe <- app.Probe(ctx) }()
		<-started
		cancel(errors.New("client left"))
		if err := <-probe; !errors.Is(err, context.Canceled) {
			t.Errorf("canceled probe got %v, want context.Canceled", err)
		}
		synctest.Wait()
		select {
		case err := <-ended:
			t.Errorf("canceling the only probe stopped the shared callback: %v", err)
		default:
		}
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-ended:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("callback got %v, want context.Canceled from Stop", err)
			}
		case <-time.After(time.Second):
			t.Error("Stop did not cancel the shared callback")
		}
	})
}

func TestPanickingCheckReportsFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{})
		app.Check("broken", func(context.Context) error { panic("boom") })
		done := backgroundRun(t, app)
		synctest.Wait()
		err := app.Probe(t.Context())
		failure, ok := errors.AsType[*CheckError](err)
		if !ok || failure.Name != "broken" || !strings.Contains(failure.Err.Error(), "boom") {
			t.Fatalf("Probe error = %v", err)
		}
		// The panic released the check, so the next probe runs it again.
		if err := app.Probe(t.Context()); err == nil {
			t.Fatal("second probe succeeded")
		}
		app.Stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
