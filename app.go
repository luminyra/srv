package srv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
)

// Config controls lifecycle timeouts and logging. Its tags let
// github.com/luminyra/conf load the durations from a file, the environment
// or flags, as part of a service's configuration; OnEvent and Logger are set
// in code.
type Config struct {
	// StartTimeout bounds how long each endpoint or hook startup step may
	// run. Zero disables the limit. A step that is still running at the
	// limit has its context canceled, with context.Cause reporting
	// context.DeadlineExceeded, and startup fails. A step that returns in
	// time keeps a context that lasts until shutdown begins, as without a
	// limit, so goroutines it starts with that context are not canceled
	// when the step returns.
	StartTimeout time.Duration `toml:"start_timeout" json:"start_timeout" env:"START_TIMEOUT" usage:"time allowed for each startup step; zero for no limit"`
	// OnEvent synchronously observes lifecycle transitions. It must return
	// promptly and be safe for concurrent calls from dependency checks.
	OnEvent func(Event) `toml:"-" json:"-"`
	// DrainDelay is the time to let load balancers observe withdrawal of readiness.
	DrainDelay time.Duration `toml:"drain_delay" json:"drain_delay" env:"DRAIN_DELAY" usage:"time for load balancers to notice that readiness is withdrawn"`
	// ShutdownTimeout bounds shutdown, including readiness withdrawal and
	// DrainDelay. The default is 30 seconds.
	ShutdownTimeout time.Duration `toml:"shutdown_timeout" json:"shutdown_timeout" env:"SHUTDOWN_TIMEOUT" default:"30s" usage:"time allowed for the whole shutdown"`
	// StageReserve is the target time reserved per later stage. The default is one second.
	StageReserve time.Duration `toml:"stage_reserve" json:"stage_reserve" env:"STAGE_RESERVE" default:"1s" usage:"shutdown time reserved for each later stage"`
	// WithdrawTimeout bounds the wait for components' SetReady(false) when
	// shutdown begins, before DrainDelay starts. Zero waits at most
	// StageReserve, less when the shutdown budget is short. Set it when a
	// component withdraws synchronously and slowly, such as a
	// disc.Announcer deregistering from Consul.
	WithdrawTimeout time.Duration `toml:"withdraw_timeout" json:"withdraw_timeout" env:"WITHDRAW_TIMEOUT" usage:"time allowed for components to withdraw readiness; zero for stage_reserve"`
	// CheckTimeout bounds each dependency check. The default is two seconds.
	CheckTimeout time.Duration `toml:"check_timeout" json:"check_timeout" env:"CHECK_TIMEOUT" default:"2s" usage:"time allowed for each dependency check"`
	// CheckInterval enables periodic dependency checks when positive.
	CheckInterval time.Duration `toml:"check_interval" json:"check_interval" env:"CHECK_INTERVAL" usage:"interval of periodic dependency checks; zero to check only on probes"`
	// Logger receives lifecycle events. The default is slog.Default().
	Logger *slog.Logger `toml:"-" json:"-"`
}

// Validate checks that no duration is negative and that readiness withdrawal
// and draining leave time for shutdown.
func (c Config) Validate() error {
	for _, f := range []struct {
		name  string
		value time.Duration
	}{
		{"start_timeout", c.StartTimeout},
		{"drain_delay", c.DrainDelay},
		{"shutdown_timeout", c.ShutdownTimeout},
		{"stage_reserve", c.StageReserve},
		{"withdraw_timeout", c.WithdrawTimeout},
		{"check_timeout", c.CheckTimeout},
		{"check_interval", c.CheckInterval},
	} {
		if f.value < 0 {
			return fmt.Errorf("srv: %s must not be negative, got %v", f.name, f.value)
		}
	}
	total := c.ShutdownTimeout
	if total == 0 {
		total = 30 * time.Second
	}
	if c.DrainDelay >= total-c.WithdrawTimeout {
		return errors.New("srv: drain_delay plus withdraw_timeout must be less than shutdown_timeout")
	}
	return nil
}

// App coordinates the lifecycle of a service. Create it with New.
type App struct {
	cfg Config

	mu              sync.Mutex
	stages          [][]Component
	names           map[string]struct{}
	checks          []*dependencyCheck
	started         bool
	stopped         bool
	closing         bool
	runCtx          context.Context
	flight          *conc.Singleflight[string, struct{}] // shares in-flight checks by name
	cancel          context.CancelFunc
	failures        []error
	late            []*lateCleanup // releases of steps that succeeded after their StartTimeout
	ready           atomic.Bool
	startupComplete atomic.Bool
}

// New validates cfg with [Config.Validate], fills in defaults and creates an
// app. It returns the validation error and no app when cfg is invalid.
func New(cfg Config) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.StageReserve == 0 {
		cfg.StageReserve = time.Second
	}
	if cfg.CheckTimeout == 0 {
		cfg.CheckTimeout = 2 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &App{cfg: cfg, names: make(map[string]struct{})}, nil
}

// Add appends components in dependency order and panics on invalid names or
// after Run has started.
func (a *App) Add(components ...Component) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.started {
		panic("srv: Add after Run")
	}
	stages := make([][]Component, 0, len(components))
	names := make(map[string]struct{})
	for _, component := range components {
		stage := component.group
		if stage == nil {
			stage = []Component{component}
		}
		for _, member := range stage {
			if member.name == "" {
				panic("srv: empty component name")
			}
			if _, exists := a.names[member.name]; exists {
				panic("srv: duplicate component " + member.name)
			}
			if _, exists := names[member.name]; exists {
				panic("srv: duplicate component " + member.name)
			}
			names[member.name] = struct{}{}
		}
		if len(stage) > 0 {
			stages = append(stages, stage)
		}
	}
	for name := range names {
		a.names[name] = struct{}{}
	}
	a.stages = append(a.stages, stages...)
}

// Stop requests shutdown without waiting. It is safe to call repeatedly.
func (a *App) Stop() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stopped = true
	if a.cancel != nil {
		a.cancel()
	}
}

// Run starts the registered components and blocks until shutdown finishes.
// Under a systemd unit of Type=notify, it tells systemd once all have started.
// Run may be called only once.
func (a *App) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	a.mu.Lock()
	if a.started {
		a.mu.Unlock()
		panic("srv: Run called more than once")
	}
	a.started = true
	a.runCtx = runCtx
	a.flight = conc.NewSingleflight[string, struct{}](runCtx)
	a.cancel = cancel
	if a.stopped {
		cancel()
	}
	a.mu.Unlock()

	stages, startErr := a.start(runCtx)
	a.mu.Lock()
	running := startErr == nil && runCtx.Err() == nil
	a.startupComplete.Store(running)
	a.ready.Store(running)
	a.mu.Unlock()
	if running {
		a.emit(Event{Kind: EventReady})
		a.cfg.Logger.Info("service ready")
		if err := notifyReady(); err != nil {
			a.cfg.Logger.Error("notify systemd", "err", err)
		}
		a.run(runCtx, stages)
	}

	a.mu.Lock()
	a.closing = true
	a.cancel = nil
	a.ready.Store(false)
	failures := a.failures
	a.mu.Unlock()
	cancel()

	shutdownCtx, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.ShutdownTimeout)
	defer cancelShutdown()
	a.emit(Event{Kind: EventStopping, Err: startErr})
	a.cfg.Logger.Info("shutdown started", "phase", PhaseShutdown)
	failures = append(failures, startErr, a.withdrawReadiness(shutdownCtx, stages))
	failures = append(failures, a.shutdown(shutdownCtx, stages, running))
	failures = append(failures, a.waitLate(shutdownCtx))
	a.cfg.Logger.Info("shutdown complete", "phase", PhaseShutdown)
	err := joinErrors(failures...)
	a.emit(Event{Kind: EventDone, Err: err})
	return err
}

type startedComponent struct {
	Component
	exited   chan struct{}
	notifier *readinessNotifier
}

func (a *App) start(ctx context.Context) ([][]startedComponent, error) {
	var stages [][]startedComponent
	var startErr error
	for _, stage := range a.stages {
		var started []startedComponent
		for _, component := range stage {
			if !component.owned {
				if startErr != nil || ctx.Err() != nil {
					continue
				}
				begin := time.Now()
				ok, err := a.startComponent(ctx, component)
				if !ok {
					startErr = err
					continue
				}
				a.emit(Event{Kind: EventStarted, Component: component.name, Duration: time.Since(begin)})
			}
			member := startedComponent{Component: component}
			if member.setReady != nil {
				member.notifier = newReadinessNotifier(func(ready bool) {
					if err := errs.Recover(func() { component.setReady(ready) }); err != nil {
						a.cfg.Logger.Error("component SetReady panicked", "component", component.name, "ready", ready, "panic", err)
					}
				})
			}
			if member.wait != nil {
				member.exited = make(chan struct{})
				go a.watch(member)
			}
			started = append(started, member)
		}
		if len(started) > 0 {
			stages = append(stages, started)
		}
	}
	return stages, startErr
}

// startComponent reports whether c started. A failure is returned as an error
// unless the run context was canceled, in which case shutdown is already the
// expected outcome and the failure is only logged. A panicking start fails
// like one that returns an error.
func (a *App) startComponent(ctx context.Context, c Component) (bool, error) {
	a.cfg.Logger.Debug("starting component", "component", c.name, "phase", PhaseStart)
	if c.start == nil {
		return true, nil
	}
	var err error
	if a.cfg.StartTimeout > 0 {
		err = a.startTimed(ctx, c)
	} else {
		err = conc.Protect(func() error { return c.start(ctx) })
	}
	switch {
	case err == nil:
		return true, nil
	case ctx.Err() != nil:
		a.cfg.Logger.Debug("component start interrupted", "component", c.name, "phase", PhaseStart, "err", err)
		return false, nil
	default:
		return false, a.componentError(c.name, PhaseStart, err)
	}
}

// startTimed bounds a step by StartTimeout. The limit cancels the step's
// context only while the step runs: a step that returns in time keeps a
// context that ends with ctx, so the goroutines it starts outlive it just as
// they do without a limit. The wait is bounded even for a step that ignores
// cancellation. If that step later succeeds, it owns the late resource until
// it can release it, and Run waits for that release within its shutdown
// budget.
func (a *App) startTimed(ctx context.Context, c Component) error {
	step, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(a.cfg.StartTimeout, func() { cancel(context.DeadlineExceeded) })
	result := make(chan error)
	go func() {
		err := conc.Protect(func() error { return c.start(step) })
		// Stop fails once the limit has passed, and step is canceled then.
		if timer.Stop() && step.Err() == nil {
			select {
			case result <- err:
				return
			case <-step.Done():
			}
		}
		if err == nil && c.shutdown != nil {
			a.releaseLate(ctx, c)
		}
	}()
	select {
	case err := <-result:
		return err
	case <-step.Done():
		return context.Cause(step)
	}
}

// lateCleanup is the release of a step that succeeded after startup stopped
// waiting for it.
type lateCleanup struct {
	name string
	done chan struct{}
	err  error // set before done is closed
}

// releaseLate shuts down c, whose start succeeded too late, with a budget of
// its own. Run waits for the release if it begins before Run's shutdown ends.
func (a *App) releaseLate(ctx context.Context, c Component) {
	late := &lateCleanup{name: c.name, done: make(chan struct{})}
	a.mu.Lock()
	a.late = append(a.late, late)
	a.mu.Unlock()
	defer close(late.done)
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.ShutdownTimeout)
	defer stop()
	end, _ := cleanup.Deadline()
	late.err = a.shutdownComponent(cleanup, cleanup, end, startedComponent{Component: c})
}

// waitLate waits within ctx for the releases of late steps that have begun.
func (a *App) waitLate(ctx context.Context) error {
	a.mu.Lock()
	late := a.late
	a.mu.Unlock()
	var failures []error
	for _, l := range late {
		if err := waitForExit(ctx, l.done); err != nil {
			failures = append(failures, a.componentError(l.name, PhaseShutdown, err))
			continue
		}
		failures = append(failures, l.err)
	}
	return joinErrors(failures...)
}

func (a *App) watch(c startedComponent) {
	defer close(c.exited)
	err := conc.Protect(c.wait)
	a.mu.Lock()
	if a.closing {
		a.mu.Unlock()
		return
	}
	if errors.Is(err, ErrUpgraded) {
		// A new process serves the inherited listeners: shut down cleanly.
		a.cancel()
		a.mu.Unlock()
		a.cfg.Logger.Info("component handed over to an upgraded process", "component", c.name)
		return
	}
	if err == nil {
		err = ErrExited
	}
	failure := &Error{Component: c.name, Phase: PhaseRun, Err: err}
	if c.onRunFailure != nil {
		c.onRunFailure()
	}
	a.failures = append(a.failures, failure)
	a.cancel()
	a.mu.Unlock()
	a.logError(failure)
}

func (a *App) componentError(name string, phase Phase, err error) error {
	failure := &Error{Component: name, Phase: phase, Err: err}
	a.logError(failure)
	return failure
}

func (a *App) logError(err *Error) {
	a.cfg.Logger.Error("component failed", "component", err.Component, "phase", err.Phase, "err", err.Err)
}
