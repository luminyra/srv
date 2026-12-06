package srv

import (
	"errors"
	"fmt"
)

// Phase identifies the lifecycle operation that failed.
type Phase string

const (
	// PhaseStart identifies a startup failure.
	PhaseStart Phase = "start"
	// PhaseRun identifies an endpoint that exited before shutdown.
	PhaseRun Phase = "run"
	// PhaseShutdown identifies a shutdown failure or timeout.
	PhaseShutdown Phase = "shutdown"
	// PhaseClose identifies a forced close failure or timeout.
	PhaseClose Phase = "close"
)

var (
	// ErrExited reports that an endpoint exited early without returning an error.
	ErrExited = errors.New("srv: endpoint exited")
	// ErrNotReady reports that the app is outside its ready lifecycle state.
	ErrNotReady = errors.New("srv: not ready")
)

// Error gives the component and lifecycle phase for an underlying error.
type Error struct {
	// Component is the registered name of the failing component.
	Component string
	// Phase identifies the operation that failed.
	Phase Phase
	// Err is the underlying failure.
	Err error
}

// Error returns the component, phase, and underlying failure.
func (e *Error) Error() string {
	return fmt.Sprintf("srv: %s %q: %v", e.Phase, e.Component, e.Err)
}

// Unwrap returns the underlying failure.
func (e *Error) Unwrap() error { return e.Err }

func joinErrors(failures ...error) error {
	var first error
	for _, err := range failures {
		if err == nil {
			continue
		}
		if first != nil {
			return errors.Join(failures...)
		}
		first = err
	}
	return first
}
