package srv

import (
	"time"

	"github.com/luminyra/errs"
)

// EventKind identifies a lifecycle transition.
type EventKind string

const (
	// EventStarted reports completion of a component's startup step.
	EventStarted EventKind = "started"
	// EventReady reports that all startup steps completed.
	EventReady EventKind = "ready"
	// EventStopping reports the start of shutdown or rollback.
	EventStopping EventKind = "stopping"
	// EventStopped reports completion of one shutdown stage.
	EventStopped EventKind = "stopped"
	// EventDone reports the final result just before Run returns.
	EventDone EventKind = "done"
	// EventCheckFailed reports a failed dependency check.
	EventCheckFailed EventKind = "check_failed"
)

// Event describes a lifecycle transition observed by Config.OnEvent.
type Event struct {
	// Kind identifies the transition.
	Kind EventKind
	// Component names the step or check. For EventStopped it joins the
	// names of the stage's members with ", " in registration order; use
	// Components for the names themselves. App-wide transitions leave it
	// empty.
	Component string
	// Components lists the members of the shutdown stage of an
	// EventStopped, in registration order. Other events leave it nil.
	Components []string
	// Duration measures the startup step or shutdown stage.
	Duration time.Duration
	// Err is the failure associated with the transition, if any.
	Err error
}

func (a *App) emit(event Event) {
	if a.cfg.OnEvent == nil {
		return
	}
	// The recovered error carries the stack of the panic, which the logger
	// expands because *errs.Error implements slog.LogValuer.
	if err := errs.Recover(func() { a.cfg.OnEvent(event) }); err != nil {
		a.cfg.Logger.Error("lifecycle event callback panicked", "kind", event.Kind, "component", event.Component, "panic", err)
	}
}
