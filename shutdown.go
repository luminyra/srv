package srv

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/errs"
)

func (a *App) shutdown(ctx context.Context, stages [][]startedComponent, running bool) error {
	if running && a.cfg.DrainDelay > 0 {
		timer := time.NewTimer(a.cfg.DrainDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
	}

	deadline, _ := ctx.Deadline()
	var failures []error
	for i, stage := range slices.Backward(stages) {
		now := time.Now()
		remaining := max(0, deadline.Sub(now))
		shares := i + 1
		hasForceWindow := slices.ContainsFunc(stage, func(c startedComponent) bool {
			return c.close != nil || c.exited != nil
		})
		if hasForceWindow {
			shares++
		}
		reserve := min(a.cfg.StageReserve, remaining/time.Duration(shares))
		end := now.Add(remaining - time.Duration(shares-1)*reserve)
		forceEnd := end
		if hasForceWindow {
			forceEnd = end.Add(reserve)
		}
		stageCtx, cancel := context.WithDeadline(ctx, end)
		stageErr := a.shutdownStage(stageCtx, ctx, forceEnd, stage)
		cancel()
		failures = append(failures, stageErr)
		if a.cfg.OnEvent != nil {
			names := make([]string, len(stage))
			for i, c := range stage {
				names[i] = c.name
			}
			a.emit(Event{Kind: EventStopped, Component: strings.Join(names, ", "), Components: names, Duration: time.Since(now), Err: stageErr})
		}
	}
	return joinErrors(failures...)
}

func (a *App) shutdownStage(ctx, parent context.Context, forceEnd time.Time, stage []startedComponent) error {
	var group sync.WaitGroup
	failures := make([]error, len(stage))
	for i, component := range stage {
		group.Go(func() {
			failures[i] = a.shutdownComponent(ctx, parent, forceEnd, component)
		})
	}
	group.Wait()
	return joinErrors(failures...)
}

func (a *App) shutdownComponent(ctx, parent context.Context, forceEnd time.Time, c startedComponent) error {
	a.cfg.Logger.Debug("shutting down component", "component", c.name, "phase", PhaseShutdown)
	if c.shutdown == nil {
		return nil
	}
	err := callBounded(ctx, func() error { return c.shutdown(ctx) })
	var failures []error
	if err != nil {
		failures = append(failures, a.componentError(c.name, PhaseShutdown, err))
	}
	forceCtx, cancel := context.WithDeadline(parent, forceEnd)
	defer cancel()
	// A failed Shutdown, whether it timed out or returned early, may leave the
	// component running, so force it closed when it supports Close.
	if err != nil && c.close != nil {
		a.cfg.Logger.Debug("forcing component closed", "component", c.name, "phase", PhaseClose)
		if err := callBounded(forceCtx, c.close); err != nil {
			failures = append(failures, a.componentError(c.name, PhaseClose, err))
		}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded) {
		// The shutdown timeout already describes this failure if Wait is still blocked.
		waitForExit(forceCtx, c.exited)
	} else if err := waitForExit(forceCtx, c.exited); err != nil {
		failures = append(failures, a.componentError(c.name, PhaseShutdown, err))
	}
	return joinErrors(failures...)
}

// waitForExit waits until exited is closed or ctx ends. It checks exited first
// so that an exit that is already done wins over a context that is also done.
func waitForExit(ctx context.Context, exited <-chan struct{}) error {
	if exited == nil {
		return nil
	}
	select {
	case <-exited:
		return nil
	default:
	}
	select {
	case <-exited:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// callBounded calls call and waits for it until ctx ends. The buffered result
// lets call return after its caller has stopped waiting. A result that is
// ready when ctx ends wins, and a panic in call is returned as an error.
func callBounded(ctx context.Context, call func() error) error {
	result := make(chan error, 1)
	go func() { result <- protect(call) }()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
	}
	select {
	case err := <-result:
		return err
	default:
		return ctx.Err()
	}
}

// protect calls fn and turns a panic into an error that keeps the panic's
// stack for logs.
func protect(fn func() error) (err error) {
	if p := errs.Recover(func() { err = fn() }); p != nil {
		return p
	}
	return err
}
