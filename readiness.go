package srv

import (
	"context"
	"fmt"
	"time"
)

type readinessNotifier struct {
	updates chan bool
	done    chan struct{}
}

func newReadinessNotifier(setReady func(bool)) *readinessNotifier {
	n := &readinessNotifier{updates: make(chan bool, 1), done: make(chan struct{})}
	go func() {
		defer close(n.done)
		for ready := range n.updates {
			setReady(ready)
		}
	}()
	return n
}

// The app is the sole publisher. Keep only the latest queued state if the
// callback is still running.
func (n *readinessNotifier) publish(ready bool) {
	select {
	case <-n.updates:
	default:
	}
	n.updates <- ready
}

func publishReadiness(stages [][]startedComponent, ready bool) {
	for _, stage := range stages {
		for _, c := range stage {
			if c.notifier != nil {
				c.notifier.publish(ready)
			}
		}
	}
}

func (a *App) withdrawReadiness(ctx context.Context, stages [][]startedComponent) error {
	deadline, _ := ctx.Deadline()
	remaining := max(0, time.Until(deadline))
	budget := min(a.cfg.StageReserve, remaining/time.Duration(len(stages)+1))
	if a.cfg.WithdrawTimeout > 0 {
		budget = min(a.cfg.WithdrawTimeout, remaining)
	}
	notifyCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	for _, stage := range stages {
		for _, c := range stage {
			if c.notifier != nil {
				c.notifier.publish(false)
				close(c.notifier.updates)
			}
		}
	}
	var failures []error
	for _, stage := range stages {
		for _, c := range stage {
			if c.notifier != nil {
				if err := waitForExit(notifyCtx, c.notifier.done); err != nil {
					err = fmt.Errorf("withdraw readiness: %w", err)
					failures = append(failures, a.componentError(c.name, PhaseShutdown, err))
				}
			}
		}
	}
	return joinErrors(failures...)
}
