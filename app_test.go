package srv

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type fakeEndpoint struct {
	start     func(context.Context) error
	shutdown  func(context.Context) error
	force     func() error
	readiness func(bool)
	exit      chan struct{}
	exited    sync.Once
	waitErr   error
}

var _ interface {
	Endpoint
	Close() error
	SetReady(bool)
} = (*fakeEndpoint)(nil)

func fakeServer() *fakeEndpoint { return &fakeEndpoint{exit: make(chan struct{})} }

func (e *fakeEndpoint) Start(ctx context.Context) error {
	if e.start != nil {
		return e.start(ctx)
	}
	return nil
}

func (e *fakeEndpoint) Wait() error {
	<-e.exit
	return e.waitErr
}

func (e *fakeEndpoint) Shutdown(ctx context.Context) error {
	if e.shutdown != nil {
		return e.shutdown(ctx)
	}
	e.finish()
	return nil
}

func (e *fakeEndpoint) Close() error {
	if e.force != nil {
		return e.force()
	}
	e.finish()
	return nil
}

func (e *fakeEndpoint) SetReady(ready bool) {
	if e.readiness != nil {
		e.readiness(ready)
	}
}

func (e *fakeEndpoint) finish() { e.exited.Do(func() { close(e.exit) }) }

func testApp(cfg Config) *App {
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	return mustNew(cfg)
}

// mustNew is New for configurations that the test knows to be valid.
func mustNew(cfg Config) *App {
	app, err := New(cfg)
	if err != nil {
		panic(err)
	}
	return app
}

func backgroundRun(t *testing.T, app *App) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- app.Run(t.Context()) }()
	return done
}

func requireError(t *testing.T, err error, name string, phase Phase, cause error) {
	t.Helper()
	for _, failure := range errorLeaves(err) {
		if e, ok := errors.AsType[*Error](failure); ok &&
			e.Component == name && e.Phase == phase && errors.Is(e, cause) {
			return
		}
	}
	t.Fatalf("got %v, want %s %q wrapping %v", err, phase, name, cause)
}

func errorLeaves(err error) []error {
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		var leaves []error
		for _, child := range multi.Unwrap() {
			leaves = append(leaves, errorLeaves(child)...)
		}
		return leaves
	}
	return []error{err}
}

func requireOrder(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestOrderedStartupAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{DrainDelay: 3 * time.Second})
		first, last := fakeServer(), fakeServer()
		releaseStartup := make(chan struct{})
		events := make(chan string, 7)
		var order []string
		readEvents := func() []string {
			for len(events) > 0 {
				order = append(order, <-events)
			}
			return order
		}
		first.start = func(context.Context) error {
			events <- "first start"
			return nil
		}
		last.start = func(context.Context) error {
			events <- "last start"
			<-releaseStartup
			return nil
		}
		first.readiness = func(ready bool) {
			if ready {
				events <- "ready"
			} else {
				events <- "unready"
			}
		}
		first.shutdown = func(context.Context) error {
			events <- "first stop"
			first.finish()
			return nil
		}
		last.shutdown = func(context.Context) error {
			events <- "last stop"
			last.finish()
			return nil
		}
		app.Add(Cleanup("shared", func(context.Context) error {
			events <- "shared stop"
			return nil
		}))
		app.Add(Serve("first", first), Serve("last", last))
		done := backgroundRun(t, app)
		synctest.Wait()
		if app.Ready() {
			t.Fatal("ready while the last endpoint is starting")
		}
		requireOrder(t, readEvents(), []string{"first start", "last start"})

		close(releaseStartup)
		synctest.Wait()
		if !app.Ready() {
			t.Fatal("not ready after both endpoints started")
		}
		app.Stop()
		synctest.Wait()
		if app.Ready() {
			t.Fatal("still ready during the drain delay")
		}
		time.Sleep(3*time.Second - time.Nanosecond)
		synctest.Wait()
		requireOrder(t, readEvents(), []string{"first start", "last start", "ready", "unready"})
		time.Sleep(time.Nanosecond)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		requireOrder(t, readEvents(), []string{
			"first start", "last start", "ready", "unready", "last stop", "first stop", "shared stop",
		})
	})
}

func TestStartupFailureRollsBackPartialStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{DrainDelay: time.Minute, ShutdownTimeout: 2 * time.Minute})
		startFailure := errors.New("startup failed")
		rollbackFailure := errors.New("rollback failed")
		var order []string
		app.Add(Cleanup("shared", func(context.Context) error {
			order = append(order, "shared")
			return rollbackFailure
		}))
		app.Add(Together(
			Hook("started", func(context.Context) error {
				order = append(order, "started start")
				return nil
			}, func(context.Context) error {
				order = append(order, "started stop")
				return nil
			}),
			Hook("failed", func(context.Context) error { return startFailure }, func(context.Context) error {
				t.Error("failed step was shut down")
				return nil
			}),
			Hook("untouched", func(context.Context) error {
				t.Error("subsequent step started")
				return nil
			}, func(context.Context) error {
				t.Error("subsequent step stopped")
				return nil
			}),
		))
		start := time.Now()
		err := app.Run(t.Context())
		requireError(t, err, "failed", PhaseStart, startFailure)
		requireError(t, err, "shared", PhaseShutdown, rollbackFailure)
		requireOrder(t, order, []string{"started start", "started stop", "shared"})
		if got := time.Since(start); got != 0 {
			t.Fatalf("rollback took %v, want no drain delay", got)
		}
	})
}

func TestCancellationDuringStartup(t *testing.T) {
	for _, stopMethod := range []string{"context", "Stop"} {
		t.Run(stopMethod, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				app := testApp(Config{})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				rollbackFailure := errors.New("rollback failed")
				var canceled, cleaned bool
				app.Add(Cleanup("before", func(ctx context.Context) error {
					cleaned = ctx.Err() == nil
					return rollbackFailure
				}), Hook("starting", func(ctx context.Context) error {
					<-ctx.Done()
					canceled = errors.Is(ctx.Err(), context.Canceled)
					return ctx.Err()
				}, nil))
				done := make(chan error, 1)
				go func() { done <- app.Run(ctx) }()
				synctest.Wait()
				if stopMethod == "context" {
					cancel()
				} else {
					app.Stop()
				}
				err := <-done
				if !canceled || !cleaned || app.Ready() {
					t.Fatalf("startup canceled=%t rollback active=%t ready=%t", canceled, cleaned, app.Ready())
				}
				requireError(t, err, "before", PhaseShutdown, rollbackFailure)
				if errors.Is(err, context.Canceled) {
					t.Fatalf("startup cancellation became a run error: %v", err)
				}
			})
		})
	}
}

func TestUnexpectedExit(t *testing.T) {
	for _, cause := range []error{nil, errors.New("listener failed")} {
		synctest.Test(t, func(t *testing.T) {
			app := testApp(Config{})
			failing, other := fakeServer(), fakeServer()
			failing.waitErr = cause
			var states []bool
			other.readiness = func(ready bool) { states = append(states, ready) }
			app.Add(Serve("exit", failing), Serve("other", other))
			done := backgroundRun(t, app)
			synctest.Wait()
			failing.finish()
			err := <-done
			want := cause
			if want == nil {
				want = ErrExited
			}
			requireError(t, err, "exit", PhaseRun, want)
			if app.Ready() || !slices.Equal(states, []bool{true, false}) {
				t.Fatalf("ready = %t, endpoint readiness = %v", app.Ready(), states)
			}
			select {
			case <-other.exit:
			default:
				t.Fatal("other endpoint was left running")
			}
		})
	}
}

func TestTogetherAndRepeatedStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := testApp(Config{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		failed := errors.New("drain failed")
		cleanupFailed := errors.New("cleanup failed")
		entered := make(chan string, 3)
		release := make(chan struct{})
		app.Add(Cleanup("shared", func(context.Context) error {
			entered <- "shared"
			return cleanupFailed
		}), Together(
			Hook("fails", nil, func(context.Context) error {
				entered <- "fails"
				return failed
			}),
			Together(Hook("waits", nil, func(ctx context.Context) error {
				entered <- "waits"
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
					return nil
				}
			})),
		))
		done := make(chan error, 1)
		go func() { done <- app.Run(ctx) }()
		synctest.Wait()
		var stops sync.WaitGroup
		stops.Go(app.Stop)
		stops.Go(app.Stop)
		stops.Go(cancel)
		stops.Wait()
		synctest.Wait()
		members := []string{<-entered, <-entered}
		slices.Sort(members)
		requireOrder(t, members, []string{"fails", "waits"})
		select {
		case step := <-entered:
			t.Fatalf("%s entered before both parallel members exited", step)
		default:
		}
		close(release)
		err := <-done
		requireError(t, err, "fails", PhaseShutdown, failed)
		requireError(t, err, "shared", PhaseShutdown, cleanupFailed)
		if step := <-entered; step != "shared" || len(entered) != 0 {
			t.Fatalf("unexpected additional cleanup: %q (%d queued)", step, len(entered))
		}
	})
}

func TestRegistrationAndSingleRun(t *testing.T) {
	app := mustNew(Config{})
	if app.cfg.ShutdownTimeout != 30*time.Second || app.cfg.StageReserve != time.Second ||
		app.cfg.CheckTimeout != 2*time.Second || app.cfg.Logger != slog.Default() {
		t.Fatalf("unexpected defaults: %+v", app.cfg)
	}
	app.Add(Together(), Hook("one", nil, nil))
	assertPanic(t, func() { app.Add(Component{}) })
	assertPanic(t, func() { app.Add(Hook("one", nil, nil)) })
	assertPanic(t, func() { app.Add(Together(Hook("two", nil, nil), Hook("two", nil, nil))) })
	app.Add(Hook("two", nil, nil))
	if err := app.Run(canceledContext(t)); err != nil {
		t.Fatal(err)
	}
	assertPanic(t, func() { app.Add(Hook("late", nil, nil)) })
	assertPanic(t, func() { _ = app.Run(t.Context()) })

	stopped := testApp(Config{})
	stopped.Add(Hook("never", func(context.Context) error {
		t.Error("app started after Stop")
		return nil
	}, nil))
	stopped.Stop()
	if err := stopped.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func canceledContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func assertPanic(t *testing.T, call func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("expected panic")
		}
	}()
	call()
}

func TestCheckRegistration(t *testing.T) {
	app := testApp(Config{})
	ok := func(context.Context) error { return nil }
	app.Check("one", ok)
	assertPanic(t, func() { app.Check("", ok) })
	assertPanic(t, func() { app.Check("nil", nil) })
	assertPanic(t, func() { app.Check("one", ok) })
	if err := app.Run(canceledContext(t)); err != nil {
		t.Fatal(err)
	}
	assertPanic(t, func() { app.Check("late", ok) })
}

func TestNilComponentsPanic(t *testing.T) {
	assertPanic(t, func() { Serve("endpoint", nil) })
	assertPanic(t, func() { Drain("drain", nil) })
	assertPanic(t, func() { Cleanup("cleanup", nil) })
}

func TestCleanupOwnershipStartsAtRegistration(t *testing.T) {
	for _, mode := range []string{"canceled before Run", "stopped before Run", "startup failure"} {
		t.Run(mode, func(t *testing.T) {
			app := testApp(Config{})
			startFailure := errors.New("start failed")
			var order []string
			entered := false
			cleanup := func(name string) Component {
				return Cleanup(name, func(ctx context.Context) error {
					if ctx.Err() != nil {
						t.Errorf("%s received a canceled cleanup context: %v", name, ctx.Err())
					}
					order = append(order, name)
					return nil
				})
			}
			app.Add(
				cleanup("shared"),
				Together(
					Hook("start", func(context.Context) error {
						entered = true
						return startFailure
					}, func(context.Context) error {
						t.Error("failed startup hook was stopped")
						return nil
					}),
					cleanup("same stage"),
				),
				cleanup("later stage"),
				Drain("drain", shutdownFunc(func(ctx context.Context) error {
					order = append(order, "drain")
					return nil
				})),
				Hook("unreached", nil, func(context.Context) error {
					t.Error("unreached hook was stopped")
					return nil
				}),
			)
			ctx := t.Context()
			switch mode {
			case "canceled before Run":
				ctx = canceledContext(t)
			case "stopped before Run":
				app.Stop()
			}
			err := app.Run(ctx)
			if want := mode == "startup failure"; entered != want {
				t.Errorf("startup attempted = %t, want %t", entered, want)
			}
			if mode == "startup failure" {
				requireError(t, err, "start", PhaseStart, startFailure)
			} else if err != nil {
				t.Fatal(err)
			}
			requireOrder(t, order, []string{"drain", "later stage", "same stage", "shared"})
		})
	}
}

func TestConfigTags(t *testing.T) {
	for field := range reflect.TypeFor[Config]().Fields() {
		tomlKey, json := field.Tag.Get("toml"), field.Tag.Get("json")
		switch field.Type.Kind() {
		case reflect.Func, reflect.Pointer:
			if tomlKey != "-" || json != "-" || field.Tag.Get("env") != "" {
				t.Errorf("%s is not configurable but has tags %q", field.Name, field.Tag)
			}
		default:
			if tomlKey == "" || tomlKey != json || field.Tag.Get("env") != strings.ToUpper(tomlKey) || field.Tag.Get("usage") == "" {
				t.Errorf("%s has tags %q", field.Name, field.Tag)
			}
		}
	}
	// The defaults in the tags are the ones New fills in.
	defaults := mustNew(Config{}).cfg
	for name, want := range map[string]time.Duration{
		"ShutdownTimeout": defaults.ShutdownTimeout,
		"StageReserve":    defaults.StageReserve,
		"CheckTimeout":    defaults.CheckTimeout,
	} {
		field, _ := reflect.TypeFor[Config]().FieldByName(name)
		if got, err := time.ParseDuration(field.Tag.Get("default")); err != nil || got != want {
			t.Errorf("%s default tag = %q, want %s", name, field.Tag.Get("default"), want)
		}
	}
	if _, err := json.Marshal(Config{OnEvent: func(Event) {}, Logger: slog.Default()}); err != nil {
		t.Fatalf("Config does not encode: %v", err)
	}
}
