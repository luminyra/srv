package srv

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/luminyra/conc"
)

// Worker runs a background task until its shutdown stage cancels the task
// context. Returning or panicking before shutdown stops the app with a
// PhaseRun error. During shutdown the app waits for run within the stage
// budget. Unlike a goroutine started by Hook's start function, whose context
// ends when shutdown begins, the task keeps running while the stages
// registered after it shut down.
func Worker(name string, run func(ctx context.Context) error) Component {
	if run == nil {
		panic("srv: nil worker " + name)
	}
	var cancel context.CancelFunc
	var runErr error
	var reported atomic.Bool
	done := make(chan struct{})
	return Component{
		name:         name,
		onRunFailure: func() { reported.Store(true) },
		start: func(ctx context.Context) error {
			work, stop := context.WithCancel(context.WithoutCancel(ctx))
			cancel = stop
			go func() {
				defer close(done)
				runErr = conc.Protect(func() error { return run(work) })
			}()
			return nil
		},
		wait: func() error {
			<-done
			return runErr
		},
		shutdown: func(ctx context.Context) error {
			cancel()
			if err := waitForExit(ctx, done); err != nil {
				return err
			}
			if reported.Load() || errors.Is(runErr, context.Canceled) {
				return nil
			}
			return runErr
		},
	}
}
