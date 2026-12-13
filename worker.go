package srv

import (
	"context"
	"errors"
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
	done := make(chan struct{})
	return Component{
		name: name,
		start: func(ctx context.Context) error {
			work, stop := context.WithCancel(context.WithoutCancel(ctx))
			cancel = stop
			go func() {
				defer close(done)
				runErr = protect(func() error { return run(work) })
			}()
			return nil
		},
		wait: func() error {
			<-done
			return runErr
		},
		shutdown: func(ctx context.Context) error {
			select {
			case <-done:
				cancel()
				return nil // The monitor reported an early exit.
			default:
			}
			cancel()
			if err := waitForExit(ctx, done); err != nil {
				return err
			}
			if errors.Is(runErr, context.Canceled) {
				return nil
			}
			return runErr
		},
	}
}
