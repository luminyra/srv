package srv

import "context"

// Endpoint is a server that accepts external requests. It may also implement
// Close() error for forced shutdown and SetReady(bool) to receive readiness changes.
type Endpoint interface {
	// Start returns after listening or equivalent initialization has completed.
	// On failure it releases any resources acquired by the attempt. ctx is
	// canceled when shutdown or startup rollback begins, before Shutdown is
	// called, or when Start is still running at Config.StartTimeout. Serve
	// work that must continue until Shutdown, such as accepted connections,
	// with a context that Start derives with context.WithoutCancel.
	Start(ctx context.Context) error
	// Wait blocks until the endpoint exits. It returns nil after Shutdown or Close.
	Wait() error
	// Shutdown stops accepting work and waits for outstanding work or context expiry.
	Shutdown(ctx context.Context) error
}

// Component is a lifecycle step or a group of steps registered with App.Add.
type Component struct {
	name         string
	start        func(context.Context) error
	shutdown     func(context.Context) error
	wait         func() error
	onRunFailure func()
	close        func() error
	setReady     func(bool)
	group        []Component
	// owned components are already initialized when registered. The app
	// releases them even if startup stops before reaching their stage.
	owned bool
}

// Serve registers an endpoint that is started, monitored, and shut down by the
// app. Startup rollback shuts it down only if its Start succeeded.
func Serve(name string, e Endpoint) Component {
	if e == nil {
		panic("srv: nil endpoint " + name)
	}
	c := drain(name, e)
	c.start = e.Start
	c.wait = e.Wait
	return c
}

// Drain registers an already initialized component that needs graceful
// shutdown, such as a gateway or a connection pool. Like Cleanup, a successful
// App.Add transfers ownership to the app: it is shut down even if startup
// fails before reaching its stage. If d also implements Close() error, the app
// calls it when Shutdown fails; if it implements SetReady(bool), it receives
// readiness changes.
func Drain(name string, d interface{ Shutdown(context.Context) error }) Component {
	if d == nil {
		panic("srv: nil component " + name)
	}
	c := drain(name, d)
	c.owned = true
	return c
}

func drain(name string, d interface{ Shutdown(context.Context) error }) Component {
	c := Component{name: name, shutdown: d.Shutdown}
	if closer, ok := d.(interface{ Close() error }); ok {
		c.close = closer.Close
	}
	if setter, ok := d.(interface{ SetReady(bool) }); ok {
		c.setReady = setter.SetReady
	}
	return c
}

// Cleanup registers a function that releases an already initialized resource.
// A successful App.Add transfers responsibility for releasing it to the app,
// even if startup stops before reaching its stage.
func Cleanup(name string, fn func(context.Context) error) Component {
	if fn == nil {
		panic("srv: nil cleanup function " + name)
	}
	return Component{name: name, shutdown: fn, owned: true}
}

// Hook registers a startup function and an optional shutdown function. Startup
// rollback calls stop only if start succeeded. Either function may be nil.
//
// The context passed to start is canceled when shutdown or startup rollback
// begins, or when start is still running at Config.StartTimeout. It is not
// canceled when start returns, so a goroutine that start launches with it
// runs until shutdown begins, whether or not StartTimeout is set. Such a
// goroutine is not waited for and stops before the stages registered after
// the hook shut down; use Worker for a task that must run until its own
// shutdown stage.
func Hook(name string, start, stop func(context.Context) error) Component {
	return Component{name: name, start: start, shutdown: stop}
}

// Together starts its members in order and shuts them down in one parallel stage.
func Together(components ...Component) Component {
	group := make([]Component, 0, len(components))
	for _, component := range components {
		if component.group != nil {
			group = append(group, component.group...)
		} else {
			group = append(group, component)
		}
	}
	return Component{group: group}
}
