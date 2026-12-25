<img align="right" src="https://images.luminyra.dev/luminyra/github/srv/logo-v5.webp" alt="Three wooden levers at different positions on a stepped base." width="96" height="96">

# srv

`srv` coordinates the lifecycle of a Go service. It starts components in
dependency order, publishes readiness, rolls back partial startup, and shuts
down in reverse dependency order. It requires Go 1.27. Besides the standard
library it depends only on [conc](https://pkg.go.dev/github.com/luminyra/conc),
whose `Singleflight` shares in-flight dependency checks; it pulls in no
third-party Go modules.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/srv/cover.webp?v=2" alt="Three keys of cream, teal and coral joined by a brass bar on a blue base, beside a teal status light." width="640">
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

	app, err := srv.New(srv.Config{DrainDelay: 5 * time.Second})
	if err != nil {
		slog.Error("invalid lifecycle configuration", "err", err)
		os.Exit(2)
	}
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
	app, err := srv.New(cfg.Lifecycle)
	if err != nil {
		return srv.UsageError(err)
	}
	// ... register components ...
	return app.Run(ctx) // ctx ends on SIGINT or SIGTERM
}
```

`srv.Version()` returns the binary's version for a `version` command or a log attribute: the main module version, such as `v1.4.0`, else the VCS revision with `+dirty` for local changes, else `devel`.

`Main` gives `run` a context from `SignalContext` and exits with 0 when it returns nil or a `flag.ErrHelp`, 2 for a `UsageError`, and 1 for any other error, which it logs with `slog.Default` as `stopped`.

`srv.HTTP` returns an `*srv.HTTPServer`; listen on `":0"` and read
`web.Addr()` after startup to learn the port. Runnable versions of this and of
`Together` and `Probe` are in the [package examples](example_test.go).

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/srv/demo.webp?v=2"><img src="https://images.luminyra.dev/luminyra/github/srv/demo.webp?v=2" alt="Startup prepares shared resources, starts gRPC and the HTTP gateway, then publishes readiness. Shutdown withdraws readiness, drains the gateway and gRPC, then releases shared resources." width="760"></a>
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

`srv.Config` carries `toml`, `json`, `env`, `default` and `usage` tags, so it can be a section of a service's configuration loaded by [conf](https://pkg.go.dev/github.com/luminyra/conf); `srv` itself does not depend on conf. `OnEvent` and `Logger` are not configurable and are set in code:

```go
type Config struct {
	Lifecycle srv.Config `toml:"lifecycle" env:"LIFECYCLE"` // APP_LIFECYCLE_SHUTDOWN_TIMEOUT=45s
}

cfg.Lifecycle.Logger = logger
app, err := srv.New(cfg.Lifecycle) // validates the configuration
if err != nil {
	return srv.UsageError(err)
}
```

`New` returns the error of `Config.Validate`, which checks that `DrainDelay + WithdrawTimeout < ShutdownTimeout` and that no duration is negative. An early worker failure is reported once in PhaseRun. Workers that finish during shutdown report errors other than context cancellation. A `Worker` and an `HTTP` endpoint run once: starting one again, for example from a second `App`, fails instead of panicking. Reserve SIGHUP for configuration reloads and SIGUSR2 for upgrades.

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
as a `*conc.Panic` with the panic's value and stack, and the app goes on with rollback or shutdown. A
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

`InternalServer` serves the probes to those who run the program, with any
other routes of theirs, on an address that clients do not reach. Added ahead of
slow startup steps, it answers while they run:

```go
internal := app.InternalServer(":9100", map[string]http.Handler{"GET /metrics": metrics})
app.Add(srv.Serve("internal", internal), migrations, server)
```

A [disc](https://pkg.go.dev/github.com/luminyra/disc) `Announcer` deregisters
synchronously in `SetReady(false)`, within its `Timeout` of five seconds by
default, so the default withdrawal wait cuts it short. Give it room, and keep
the drain delay and the stages within the shutdown budget:

```go
app, err := srv.New(srv.Config{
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

## Listen with socket options

`srv.ListenConfig` opens listeners with `SO_REUSEPORT`, `SO_REUSEADDR`, TCP
keep-alive settings and an optional `Control` hook for other socket options.
Pass it to `HTTPServer.Bind`, or to `UpgradeConfig.Listen` for the sockets an
`Upgrader` opens itself:

```go
lc := srv.ListenConfig{
	ReusePort:       true, // several processes or servers share :8080
	KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 30 * time.Second, Interval: 10 * time.Second, Count: 3},
}
web := srv.HTTP(":8080", server).Bind(lc)
```

`ReusePort` works on Linux, macOS and the BSDs; `ReuseAddr` on Unix, where Go
already sets it on TCP listeners, so it matters for `ListenPacket`. Elsewhere
`Listen` fails with an error that wraps `errors.ErrUnsupported`. `KeepAlive`
and `KeepAliveConfig` mean what they mean in `net.ListenConfig`. Any type with
`Listen(ctx, network, address) (net.Listener, error)` is a `srv.Binder`.

## Rotate TLS certificates

`srv.HTTP` serves TLS when the server's `TLSConfig` has `Certificates`,
`GetCertificate` or `GetConfigForClient`. `ServeTLS` clones the configuration
at `Start`, so later changes to its fields have no effect, but the callbacks
run on every handshake. A `GetCertificate` that returns the current
certificate rotates it for new connections without a restart; established
connections keep theirs:

```go
var cert atomic.Pointer[tls.Certificate] // swapped by whatever reloads the files
server.TLSConfig = &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return cert.Load(), nil
}}
```

`srv` does not watch certificate files itself.

## Upgrade the binary without downtime

An `Upgrader` replaces a running process with a new binary while its
listening sockets keep accepting, like
[tableflip](https://github.com/cloudflare/tableflip), on the standard library
alone:

```go
upgrader, err := srv.NewUpgrader(srv.UpgradeConfig{
	Signal:  syscall.SIGUSR2,    // or call upgrader.Upgrade(ctx), for example from an admin endpoint
	PIDFile: "/run/orders.pid", // optional: names the current generation
})
if err != nil {
	return err
}
web := srv.HTTP(":8080", server).Bind(upgrader)
app.Add(
	srv.Serve("upgrader", upgrader),
	srv.Serve("http", web),
)
return app.Run(ctx) // nil after a handoff
```

Install the new binary over the old one and send `SIGUSR2`. The handoff then
runs like this:

1. `Upgrade` starts the binary at `UpgradeConfig.Path`, by default the
   running executable resolved again, with the same arguments and
   environment. Each open listener is passed as an inherited descriptor, and
   `SRV_UPGRADE_FDS` names them by network and address.
2. The new process builds its app as usual. `Bind(upgrader)` gets each
   listener back by the same network and address and listens afresh for any
   address it did not inherit, as on a first start. Both processes accept
   from the same socket, so no connection is refused.
3. When the new app is ready (every component started and, with
   `CheckInterval`, the checks passed), the upgrader's `SetReady(true)` writes
   the PID file and signals the old process over a pipe.
4. The old upgrader's `Wait` returns `srv.ErrUpgraded`. The app takes that as
   a clean stop: it withdraws readiness, waits `DrainDelay`, shuts its
   endpoints down so that requests in flight complete, and `Run` returns nil.

Only one upgrade runs at a time: another `Upgrade` returns
`ErrUpgradeInProgress`. `Upgrade` returns `ErrNotReady` before the process is
ready, so a generation that is still starting cannot be replaced. If the new
process exits, closes the pipe or is still not ready after `ReadyTimeout` (one
minute by default), it is killed, `Upgrade` returns the reason with its exit
status, and the old process keeps serving; the next upgrade may follow at
once. Shutting the old process down kills a new process that is not ready yet.
On `Shutdown` the upgrader removes its PID file unless a new process has taken
it over.

Without an `App`, call `Listen`, `Ready` once serving, and shut down when
`Exit` is closed. `HasParent` reports whether the process was started by an
upgrade and has yet to call `Ready`.

Upgrades need Unix. On other platforms `Listen` behaves like `ListenConfig`
and `Upgrade` returns `ErrUpgradeUnsupported`. The new process is a child of
the old one and outlives it, so under systemd point `PIDFile=` at the
upgrader's file for systemd to follow the new main process. Under Kubernetes,
roll Pods instead. A [disc](https://pkg.go.dev/github.com/luminyra/disc)
`Announcer` puts the process ID in its default instance ID, so the two
generations register separately and the old one's deregistration leaves the
new one's entry in place. If you set `Instance.ID` yourself, make it differ
between generations too.

## Run under systemd

Give the unit `Type=notify`:

```ini
[Service]
Type=notify
ExecStart=/opt/orders/orders -config /etc/orders/orders.toml
```

`App.Run` then tells systemd when every component has started, so
`systemctl start` and `restart` wait for startup steps such as migrations, and
fail if one of them does. systemd waits `TimeoutStartSec`, 90 seconds by
default. It hears about startup only: a dependency check that fails later
shows in `ReadyHandler`, not in `systemctl status`.

## Development

Run `make check` to check formatting and module files, run `go vet`, and run
shuffled race tests with a 95% statement coverage gate.
