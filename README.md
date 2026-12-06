# srv

`srv` coordinates the lifecycle of a Go service. It starts components in
dependency order, publishes readiness, rolls back partial startup, and shuts
down in reverse dependency order. It requires Go 1.27. Besides the standard
library it depends only on [conc](https://pkg.go.dev/github.com/luminyra/conc),
whose `Singleflight` shares in-flight dependency checks; it pulls in no
third-party Go modules.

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

`srv.HTTP` returns an `*srv.HTTPServer`; listen on `":0"` and read
`web.Addr()` after startup to learn the port. Runnable versions of this and of
`Together` and `Probe` are in the [package examples](example_test.go).

## Run the HTTP example

```sh
make examples
```

The [example](examples/http/main.go) listens on `127.0.0.1:8080`. Request
`/readyz` for readiness and `/livez` for liveness. Press Ctrl+C to start
shutdown. A second interrupt during shutdown exits with status 130
(128+signo, as shells report it), and `context.Cause` of the signal context
names the signal that started shutdown.

The [multi-protocol journal service](examples/service/README.md) exercises native
gRPC, HTTP and streaming HTTP, SSE, and WebSocket alongside readiness, rollback,
and forced shutdown. Its dependencies live in a separate example module.

## Register components

- Use `Serve` for an endpoint with `Start`, `Wait`, and `Shutdown`. It is shut
  down only if its `Start` succeeded.
- Use `Drain` for an initialized component that needs `Shutdown`, and
  `Cleanup` for one that needs a release function. Both transfer ownership to
  the app when they are registered, so they are released even if startup fails
  before reaching their stage.
- Use `Hook` to pair a startup step with an optional shutdown function.
- Use `Together` for components that can shut down in parallel. Their
  startup still follows registration order.

Register shared resources first so they stay available while their dependents
shut down. Startup failure rolls back the steps that succeeded and runs all
registered `Drain` and `Cleanup` components. If an endpoint exits early, the app shuts down
and returns an error for that endpoint.
Use `errors.AsType[*srv.Error]` for the component and phase and `errors.Is`
to match the original error.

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

`ShutdownTimeout` includes readiness withdrawal and the drain delay. The app
reports a timeout for a blocked `SetReady` notification and continues cleanup.
When the remaining budget is too small, the app reduces the per-stage
reservation. If a component's `Shutdown` fails, by timing out or by returning
an error early, the app attempts its optional `Close`. A blocked `Close` can outlive the app's wait for it. The app reports the
timeout and continues cleanup.

The [application example in DESIGN.md](DESIGN.md#2-使用方式) shows how to
register a `trans.Endpoint`, gateway, and `ioc` container, and how to inject a
logger backed by [sl](https://github.com/luminyra/sl) through `Config.Logger`.
This lets the application share its log formatting and redaction policies with
`srv`.

## Development

Run `make check` to check formatting and module files, run `go vet`, and run
shuffled race tests with a 95% statement coverage gate.
