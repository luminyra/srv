package srv

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
)

// CheckError reports a failed dependency check. Probe returns one per failing
// check, joined with errors.Join; find them with errors.AsType or by walking
// the Unwrap() []error tree.
type CheckError struct {
	// Name is the name the check was registered with.
	Name string
	// Err is the check's failure, a timeout, or a recovered panic.
	Err error
}

// Error returns the check name and its failure.
func (e *CheckError) Error() string { return fmt.Sprintf("srv: check %q: %v", e.Name, e.Err) }

// Unwrap returns the check's failure.
func (e *CheckError) Unwrap() error { return e.Err }

type dependencyCheck struct {
	name string
	fn   func(context.Context) error

	// Accessed only by the flight callback for this check, which runs at most
	// once at a time. A timed-out check keeps this result channel until its
	// underlying callback has actually returned.
	unfinished <-chan error
}

// run joins the in-flight invocation of c or starts one. The flight's work
// context is the app's run context, so Stop cancels running checks and keeps
// new ones from starting. Canceling ctx ends only this caller's wait.
func (c *dependencyCheck) run(ctx context.Context, flight *conc.Singleflight[string, struct{}], timeout time.Duration, emit func(Event)) error {
	deadline := time.Now().Add(timeout)
	_, err := flight.Do(ctx, c.name, func(work context.Context) (struct{}, error) {
		err := c.runCheck(work, deadline)
		if err != nil && work.Err() == nil {
			emit(Event{Kind: EventCheckFailed, Component: c.name, Err: err})
		}
		return struct{}{}, err
	})
	if waitErr := ctx.Err(); waitErr != nil {
		return waitErr
	}
	return err
}

// runCheck calls fn with a deadline and returns when either fn returns or the
// deadline passes, even if fn ignores its context.
func (c *dependencyCheck) runCheck(work context.Context, deadline time.Time) error {
	if c.unfinished != nil {
		select {
		case <-c.unfinished:
			c.unfinished = nil
		default:
			return context.DeadlineExceeded
		}
	}

	checkCtx, cancel := context.WithDeadline(work, deadline)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		err := c.invoke(checkCtx)
		if ctxErr := checkCtx.Err(); ctxErr != nil {
			err = ctxErr
		}
		result <- err
	}()
	select {
	case err := <-result:
		return err
	case <-checkCtx.Done():
		select {
		case err := <-result:
			return err
		default:
			c.unfinished = result
			return checkCtx.Err()
		}
	}
}

// invoke turns a panicking check into a failure instead of crashing the process.
// The failure keeps the stack of the panic for logs.
func (c *dependencyCheck) invoke(ctx context.Context) (err error) {
	if p := errs.Recover(func() { err = c.fn(ctx) }); p != nil {
		return p
	}
	return err
}

// Check registers a named dependency check. It panics if name is empty or
// already registered, if fn is nil, or after Run has started, like Add.
// Different checks run concurrently; overlapping probes share one invocation
// of each check. A panic in fn is reported as a failure of that check.
func (a *App) Check(name string, fn func(context.Context) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case a.started:
		panic("srv: Check after Run")
	case name == "":
		panic("srv: empty check name")
	case fn == nil:
		panic("srv: nil check " + name)
	case slices.ContainsFunc(a.checks, func(c *dependencyCheck) bool { return c.name == name }):
		panic("srv: duplicate check " + name)
	}
	a.checks = append(a.checks, &dependencyCheck{name: name, fn: fn})
}

// Ready reports lifecycle readiness only: whether the app has finished startup
// and has yet to begin shutdown. It is cheap and runs no checks. Use Probe to
// include dependency checks.
func (a *App) Ready() bool { return a.ready.Load() }

// Probe reports whether the service can take traffic: it returns ErrNotReady
// unless Ready is true, and otherwise runs the registered dependency checks in
// parallel, each with its own CheckTimeout. Failures are *CheckError values
// joined with errors.Join. ReadyHandler serves the same result over HTTP.
func (a *App) Probe(ctx context.Context) error {
	_, err := a.probe(ctx)
	return err
}

func (a *App) probe(ctx context.Context) ([]string, error) {
	if !a.Ready() {
		return nil, ErrNotReady
	}
	a.mu.Lock()
	checks := slices.Clone(a.checks)
	lifetime, flight := a.runCtx, a.flight
	a.mu.Unlock()

	var group sync.WaitGroup
	results := make([]error, len(checks))
	for i, check := range checks {
		group.Go(func() {
			results[i] = check.run(ctx, flight, a.cfg.CheckTimeout, a.emit)
		})
	}
	group.Wait()
	// Stop cancels the lifetime before Run can withdraw lifecycle readiness.
	if lifetime.Err() != nil || !a.Ready() {
		return nil, ErrNotReady
	}
	var failed []string
	var failures []error
	for i, err := range results {
		if err != nil {
			name := checks[i].name
			failed = append(failed, name)
			failures = append(failures, &CheckError{Name: name, Err: err})
		}
	}
	return failed, joinErrors(failures...)
}

// ReadyHandler returns a readiness probe backed by Probe. It responds with 200
// and "ok" when ready, and with 503 otherwise: the body is "not ready" outside
// the ready lifecycle state and lists only the failing check names when a
// dependency check fails.
func (a *App) ReadyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failed, err := a.probe(r.Context())
		switch {
		case err == nil:
			_, _ = w.Write([]byte("ok"))
		case len(failed) == 0:
			http.Error(w, "not ready", http.StatusServiceUnavailable)
		default:
			http.Error(w, strings.Join(failed, "\n"), http.StatusServiceUnavailable)
		}
	})
}

// StartedHandler returns a startup probe. It serves 503 until every startup
// step completes, then serves 200 throughout the rest of the app's lifetime.
func (a *App) StartedHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !a.startupComplete.Load() {
			http.Error(w, "not started", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
}

// LiveHandler returns a liveness probe that responds with 200 whenever the
// process can serve requests, including during shutdown, so that the platform
// does not restart a process that is draining. It needs no App.
func LiveHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
}

// run publishes readiness to components until ctx ends. With a positive
// CheckInterval it runs the checks once before the first publication, so that
// a dependency that is already down never shows as ready, and then on every tick.
func (a *App) run(ctx context.Context, stages [][]startedComponent) {
	if a.cfg.CheckInterval <= 0 {
		publishReadiness(stages, true)
		<-ctx.Done()
		return
	}
	refresh := func() {
		err := a.Probe(ctx)
		if ctx.Err() == nil {
			publishReadiness(stages, err == nil)
		}
	}
	refresh()
	ticker := time.NewTicker(a.cfg.CheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refresh()
		}
	}
}
