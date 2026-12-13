package srv

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/errs"
)

// Config controls lifecycle timeouts and logging.
type Config struct {
	// StartTimeout bounds each endpoint or hook startup step. Zero disables the limit.
	StartTimeout time.Duration
	// OnEvent synchronously observes lifecycle transitions. It must return
	// promptly and be safe for concurrent calls from dependency checks.
	OnEvent func(Event)
	// DrainDelay is the time to let load balancers observe withdrawal of readiness.
	DrainDelay time.Duration
	// ShutdownTimeout bounds shutdown, including DrainDelay. The default is 30 seconds.
	ShutdownTimeout time.Duration
	// StageReserve is the target time reserved per later stage. The default is one second.
	StageReserve time.Duration
	// CheckTimeout bounds each dependency check. The default is two seconds.
	CheckTimeout time.Duration
	// CheckInterval enables periodic dependency checks when positive.
	CheckInterval time.Duration
	// Logger receives lifecycle events. The default is slog.Default().
	Logger *slog.Logger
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
	ready           atomic.Bool
	startupComplete atomic.Bool
}

// New creates an app with the supplied configuration and fills in defaults.
func New(cfg Config) *App {
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.StageReserve <= 0 {
		cfg.StageReserve = time.Second
	}
	if cfg.CheckTimeout <= 0 {
		cfg.CheckTimeout = 2 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &App{cfg: cfg, names: make(map[string]struct{})}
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
		err = protect(func() error { return c.start(ctx) })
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

// startTimed bounds even a step that ignores cancellation. If that step later
// succeeds, it owns the late resource until it can release it.
func (a *App) startTimed(ctx context.Context, c Component) error {
	step, cancel := context.WithTimeout(ctx, a.cfg.StartTimeout)
	defer cancel()
	result := make(chan error)
	go func() {
		err := protect(func() error { return c.start(step) })
		if step.Err() == nil {
			select {
			case result <- err:
				return
			case <-step.Done():
			}
		}
		if err == nil && c.shutdown != nil {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.ShutdownTimeout)
			defer stop()
			end, _ := cleanup.Deadline()
			a.shutdownComponent(cleanup, cleanup, end, startedComponent{Component: c})
		}
	}()
	select {
	case err := <-result:
		return err
	case <-step.Done():
		return step.Err()
	}
}

func (a *App) watch(c startedComponent) {
	defer close(c.exited)
	err := protect(c.wait)
	a.mu.Lock()
	if a.closing {
		a.mu.Unlock()
		return
	}
	if err == nil {
		err = ErrExited
	}
	failure := &Error{Component: c.name, Phase: PhaseRun, Err: err}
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
