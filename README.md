<img align="right" src="https://images.luminyra.dev/luminyra/github/srv/logo.webp" alt="A brass rod links three colored keys on a stepped blue base beside a small status light." width="96" height="96">

# srv

`srv` coordinates the lifecycle of a Go service. It starts components in
dependency order, publishes readiness, rolls back partial startup, and shuts
down in reverse dependency order. It requires Go 1.27. Besides the standard
library it depends only on [conc](https://pkg.go.dev/github.com/luminyra/conc),
whose `Singleflight` shares in-flight dependency checks; it pulls in no
third-party Go modules.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/srv/cover.webp" alt="Three keys of cream, teal and coral joined by a brass bar on a blue base, beside a teal status light." width="640">
</p>

```sh
go get github.com/luminyra/srv
```

## Quick start

```go
func main() {
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()

	db := openDB() // an initialized resource with Close

	app := srv.New(srv.Config{DrainDelay: 5 * time.Second})
	mux := http.NewServeMux()
	mux.Handle("GET /startz", app.StartedHandler())
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())
	mux.Handle("/", newHandler(db))

	web := srv.HTTP(":8080", &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second})
	app.Add(
		srv.Cleanup("db", func(context.Context) error { return db.Close() }), // first in, last out
		srv.Serve("http", web),
	)
	app.Check("db", db.PingContext)

	if err := app.Run(ctx); err != nil {
		slog.Error("service stopped", "err", err)
		os.Exit(1)
	}
}
```

### Let Main handle signals and the exit status

```go
func main() { srv.Main(run) }

func run(ctx context.Context) error {
	cfg, err := loadConfig()
	if err != nil {
		return srv.UsageError(err) // printed to stderr, exit status 2
	}
	// ... build the app ...
	return app.Run(ctx) // ctx ends on SIGINT or SIGTERM
}
```

`Main` gives `run` a context from `SignalContext` and exits with 0 when it returns nil or a `flag.ErrHelp`, 2 for a `UsageError`, and 1 for any other error, which it logs with `slog.Default` as `stopped`.

`srv.HTTP` returns an `*srv.HTTPServer`; listen on `":0"` and read
`web.Addr()` after startup to learn the port. Runnable versions of this and of
`Together` and `Probe` are in the [package examples](example_test.go).

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/srv/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/srv/demo.webp" alt="Startup prepares shared resources, starts gRPC and the HTTP gateway, then publishes readiness. Shutdown withdraws readiness, drains the gateway and gRPC, then releases shared resources." width="760"></a>
</p>

## Run the HTTP example

```sh
make examples
```

The [example](examples/http/main.go) listens on `127.0.0.1:8080`.
`GET /v1/orders/{id}` looks up one of two orders in memory. From a second terminal:

```sh
curl -s http://127.0.0.1:8080/v1/orders/1  # alice, 2 × SKU-TEA, PAID
curl -s http://127.0.0.1:8080/v1/orders/2  # bob, 1 × SKU-MUG, SHIPPED
curl -i http://127.0.0.1:8080/v1/orders/99 # 404 with {"error":"order not found"}
```

Use `/readyz` for readiness and `/livez` for liveness. Press Ctrl+C to start
shutdown. A second interrupt during shutdown exits with status 130
(128+signo, as shells report it), and `context.Cause` of the signal context
names the signal that started shutdown.

The [multi-protocol order service](examples/service/README.md) exercises native
gRPC, HTTP and streaming HTTP, SSE, and WebSocket alongside readiness, rollback,
and forced shutdown. Its dependencies live in a separate example module.

## Load the lifecycle settings

`srv.Config` carries `yaml`, `json`, `env`, `default` and `usage` tags, so it can be a section of a service's configuration loaded by [conf](https://pkg.go.dev/github.com/luminyra/conf); `srv` itself does not depend on conf. `OnEvent` and `Logger` are not configurable and are set in code:

```go
type Config struct {
	Lifecycle srv.Config `yaml:"lifecycle" env:"LIFECYCLE"` // APP_LIFECYCLE_SHUTDOWN_TIMEOUT=45s
}

cfg.Lifecycle.Logger = logger
app := srv.New(cfg.Lifecycle)
```

## Register components

- Use `Serve` for an endpoint with `Start`, `Wait`, and `Shutdown`. It is shut
  down only if its `Start` succeeded.
- Use `Drain` for an initialized component that needs `Shutdown`, and
  `Cleanup` for one that needs a release function. Both transfer ownership to
  the app when they are registered, so they are released even if startup fails
  before reaching their stage.
- Use `Hook` to pair a startup step with an optional shutdown function.
- Use `Worker` for a function that runs until its context is canceled. An early
  return stops the app with a `PhaseRun` error. Its shutdown stage cancels the
  function and waits within the stage budget.
- Use `Together` for components that can shut down in parallel. Their
  startup still follows registration order.

Register shared resources first so they stay available while their dependents
shut down. Startup failure rolls back the steps that succeeded and runs all
registered `Drain` and `Cleanup` components. If an endpoint exits early, the app shuts down
and returns an error for that endpoint.
Use `errors.AsType[*srv.Error]` for the component and phase and `errors.Is`
to match the original error.

Set `Config.StartTimeout` to bound each startup step. The default is unlimited.
A step that is still running at the limit has its context canceled, with
`context.Cause` reporting `context.DeadlineExceeded`, and triggers rollback with
a `PhaseStart` error wrapping `context.DeadlineExceeded`. If such a step
succeeds later anyway, the app shuts it down, and `Run` waits for that release
within its shutdown budget when it has begun by then. `StartedHandler` serves
503 until startup succeeds, then 200 through shutdown.

The context that `Start` and a `Hook`'s start function receive is not canceled
when they return, with or without `StartTimeout`: it ends when shutdown or
startup rollback begins. A goroutine started with it therefore runs while the
app runs, but it is not waited for and stops before the components registered
after it shut down. Use `Worker` for a background task that must keep running
until its own shutdown stage, or derive a context with `context.WithoutCancel`
and stop the task in `Shutdown`, as endpoints do.

A panic in a component's `Start`, `Wait`, `Shutdown`, `Close`, or `Worker`
function is reported as that component's failure in the matching phase,
with the panic's stack, and the app goes on with rollback or shutdown. A
panicking `SetReady` is logged.

`Config.OnEvent` receives synchronous notifications for component startup,
readiness, shutdown, failed dependency checks, and completion. Use
`Event.Duration` to measure startup steps and shutdown stages, and
`Event.Components` for the members of a stopped stage. The callback
must return promptly and handle concurrent checks. The app logs callback panics.

`Ready` reports lifecycle readiness only and runs no checks. `Probe` and
`ReadyHandler` also run the dependency checks registered with `Check`, each
with its own timeout. `Check` panics on an empty, duplicate, or nil check and
after `Run`, like `Add`. A panicking check is reported as a failure. Failures
are `*srv.CheckError` values joined with `errors.Join`. Concurrent probes share
the same in-flight check and its deadline. Canceling a probe ends its wait. A
check that is still running after its deadline reports a timeout to new probes
until the callback returns. A positive `CheckInterval` propagates dependency
status to components that implement `SetReady(bool)`; the first propagation
waits for one round of checks, so a dependency that is already down never shows
as ready.

`ShutdownTimeout` includes readiness withdrawal and the drain delay. When
shutdown begins, the app waits for every `SetReady(false)` to return before the
drain delay starts, at most `StageReserve` (less when the budget is short) or
`WithdrawTimeout` when it is set. The app reports a timeout for a blocked
`SetReady` notification and continues cleanup.

A [disc](https://pkg.go.dev/github.com/luminyra/disc) `Announcer` deregisters
synchronously in `SetReady(false)`, within its `Timeout` of five seconds by
default, so the default withdrawal wait cuts it short. Give it room, and keep
the drain delay and the stages within the shutdown budget:

```go
app := srv.New(srv.Config{
	WithdrawTimeout: 6 * time.Second,  // the Announcer's Timeout plus a margin
	DrainDelay:      5 * time.Second,  // starts once the instance is deregistered
	ShutdownTimeout: 30 * time.Second, // withdrawal + drain + every stage
})
```
When the remaining budget is too small, the app reduces the per-stage
reservation. If a component's `Shutdown` fails, by timing out or by returning
an error early, the app attempts its optional `Close`. A blocked `Close` can outlive the app's wait for it. The app reports the
timeout and continues cleanup.

The [order service example](examples/service/main.go) shows how to
register a `trans.Endpoint`, gateway, and `ioc` container, and how to inject a
logger backed by [sl](https://github.com/luminyra/sl) through `Config.Logger`.
This lets the application share its log formatting and redaction policies with
`srv`.

## Development

Run `make check` to check formatting and module files, run `go vet`, and run
shuffled race tests with a 95% statement coverage gate.
