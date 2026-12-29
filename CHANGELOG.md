# Changelog

## [Unreleased]

## [0.10.1] - 2026-12-29

Released as `v0.10.1`.

### Dependencies

- [`srv`](https://github.com/luminyra/srv/compare/v0.10.0...v0.10.1) updates its Go module dependencies, including `conc v0.6.0`.

## [0.10.0] - 2026-12-26

Released as `v0.10.0`.

### Added

- `App.Run` tells systemd when the service is ready, if its unit has `Type=notify`. `systemctl start` and `restart` then wait for the startup steps, such as migrations, and fail if one of them does. Elsewhere, without `NOTIFY_SOCKET` in the environment, nothing changes.

## [0.9.0] - 2026-12-23

Released as `v0.9.0`.

### Changed

- `Config.Validate`, and so `New`, refuses a negative `StartTimeout`, `StageReserve`, `CheckTimeout` or `CheckInterval` and names the field. Before, a negative `StartTimeout` meant no limit, a negative `CheckInterval` turned periodic checks off, and the other two fell back to their defaults, so a typing error went unnoticed. Use zero for these.

## [0.8.2] - 2026-12-20

Released as `v0.8.2`.

### Fixed

- Starting a `Worker` or an `HTTP` endpoint a second time, for example by adding the same component to two apps, returns an error instead of panicking later on a doubly closed channel.

### Changed

- The upgrade end-to-end test waits for the second generation to serve instead of sleeping a fixed time; shutdown tests use `time.Until`.

## [0.8.1] - 2026-12-18

Released as `v0.8.1`.

### Changed

- A panic in a component's `Start`, `Wait`, `Shutdown` or `Close`, in a `Worker` function, or in a check is now reported as a `*conc.Panic` from `github.com/luminyra/conc` v0.5.0 instead of an `*errs.Error`. It keeps the panic value and stack and unwraps a panicked error, but its text changes from `panic: <value>` to `conc: task panicked: <value>` followed by the stack, and it is logged as that text instead of as a structured `errs` value. Use `errors.AsType[*conc.Panic]` to recognize it. Panics in `SetReady` and `Config.OnEvent`, which are only logged, are unchanged.
- A `Shutdown` or `Close` that calls `runtime.Goexit` now fails at once with `conc.ErrGoexit` instead of holding its stage until the stage budget ends.

## [0.8.0] - 2026-12-18

Released as `v0.8.0`.

### Added

- `Version` returns the version of the running binary: the main module version, else the VCS revision with `+dirty` for a modified working tree, else `devel`. It replaces the `version()` function that services copy into their `main` package.

### Changed

- **Breaking:** `New` returns `(*App, error)` and validates its configuration with `Config.Validate`, returning that error and no `App` when, for example, `DrainDelay + WithdrawTimeout` does not leave time within `ShutdownTimeout`. Before, an invalid configuration was accepted. Replace `app := srv.New(cfg)` with `app, err := srv.New(cfg)` and handle the error, for example with `return srv.UsageError(err)` under `Main`.

## [0.7.0] - 2026-12-16

Released as `v0.7.0`.

### Changed

- Configuration structs carry `toml` tags instead of `yaml` tags, so services load them from TOML files with `github.com/luminyra/codec/toml` and `conf`. YAML configuration files no longer fill them. The README examples use TOML.

## [0.6.0] - 2026-12-15

Released as `v0.6.0`.

- Report early worker failures once in PhaseRun and retain previously unreported shutdown errors.

- Keep errors from workers finishing during shutdown, validate shutdown budgets and recommend SIGUSR2 for upgrades alongside SIGHUP reloads.

## [0.5.0] - 2026-12-15

Released as `v0.5.0`.

### Added

- `App.InternalServer` returns a server for `/livez`, `/readyz` and routes such as `/metrics`, on an address that clients do not reach.

## [0.4.0] - 2026-12-14

Released as `v0.4.0`.

### Added

- `Upgrader` replaces a running process with a new binary without refusing connections, on Unix. `Upgrade`, or `UpgradeConfig.Signal` such as `SIGHUP`, starts the binary with the open listeners as inherited descriptors and waits for it to become ready over a pipe; the new process gets each listener back by network and address through `Listen` and listens afresh for the others. As an App endpoint, the upgrader signals the old process when the new app is ready, and the old one's `Wait` returns `ErrUpgraded`, so its App drains and shuts down. One upgrade runs at a time (`ErrUpgradeInProgress`); a new process that exits or misses `UpgradeConfig.ReadyTimeout` is killed and the old one keeps serving. `UpgradeConfig.PIDFile` names the current generation. On other platforms `Upgrade` returns `ErrUpgradeUnsupported`.
- `ListenConfig` opens listeners with `SO_REUSEPORT` (Linux, macOS, the BSDs), `SO_REUSEADDR`, TCP keep-alive settings and a `Control` hook; `ListenPacket` applies the socket options to packet listeners.
- `HTTPServer.Bind` opens the server's listener with a `Binder`, such as a `ListenConfig` or an `Upgrader`.

### Changed

- **An endpoint whose `Wait` returns an error that wraps `ErrUpgraded` stops the App cleanly**, without a `PhaseRun` failure.
- `HTTP` documents that `ServeTLS` clones `TLSConfig` at `Start` and that a `GetCertificate` returning a swapped certificate rotates it for new connections.

## [0.3.0] - 2026-12-14

Released as `v0.3.0`.

### Added

- `Main` runs a command's main function with a signal context and exits with 0, 2 for an error marked with `UsageError`, or 1 for any other error, which it logs.
- `Config.WithdrawTimeout` bounds the wait for `SetReady(false)` when shutdown begins. Zero keeps the previous bound, at most `StageReserve`. Set it to more than a `disc.Announcer`'s `Timeout` so that its synchronous deregistration finishes before the drain delay starts.
- `Config` carries `yaml`, `json`, `env`, `default` and `usage` tags in conf's style, so it can be loaded as a section of a service's configuration. `OnEvent` and `Logger` are tagged `yaml:"-" json:"-"`.
- `Event.Components` lists the members of the shutdown stage reported by `EventStopped`. `Event.Component` still joins them with ", ".

### Changed

- With `Config.StartTimeout` set, the context passed to `Start` and to a `Hook`'s start function is no longer canceled when the step returns. As without a limit, it ends when shutdown or startup rollback begins, so a goroutine that the step starts with it keeps running. The limit cancels the context only if the step is still running then; the context reports no deadline, and `context.Cause`, rather than `Err`, reports `context.DeadlineExceeded`. The startup error is unchanged.
- A panic in a component's `Start`, `Wait`, `Shutdown` or `Close`, or in a `Worker` function, is returned as that component's `*Error` for the matching phase, with the panic's stack, instead of crashing the process and skipping the remaining stages. A panicking `SetReady` is logged.
- `Run` waits, within its shutdown budget, for the release of a startup step that succeeded after its `StartTimeout` when that release has begun, and returns its error.

### Fixed

- A `Shutdown` or `Close` that returns at about its deadline keeps its own result, instead of being reported as `context.DeadlineExceeded` and, for a successful `Shutdown`, forced closed.

## [0.2.0] - 2026-12-09

### Added

- `Worker` runs a background function under the app's shutdown budget.
- `Config.StartTimeout` limits each startup step. `App.StartedHandler`
  exposes the one-way startup transition for Kubernetes startup probes.
- `Config.OnEvent` observes component startup, readiness, failed checks,
  shutdown stages and the final result with typed `Event` values.

## [0.1.0] - 2026-12-06

First release.

### Added

- `App`: service lifecycle coordination with sequential startup, startup
  rollback, endpoint monitoring, and budgeted shutdown in reverse registration
  order; `Together` shuts a stage down in parallel.
- Components: `Serve` for endpoints, `Drain` and `Cleanup` for initialized
  resources (owned from registration, so a startup failure still closes them),
  and `Hook` for startup steps.
- Readiness: `App.Ready`, dependency checks with `App.Check` and `App.Probe`
  (failures reported as `*CheckError`), `ReadyHandler` and `LiveHandler`.
- `HTTP(addr, server)`, a standard-library HTTP endpoint whose `Addr` reports
  the bound address.
- `SignalContext`, whose `context.Cause` names the signal; a second signal
  exits with status 128+signo.
- Structured lifecycle errors (`*Error` with component and phase).
- Package examples, a runnable HTTP example, and a multi-protocol journal
  service composed with ioc and trans.
- Requires Go 1.27 or later.
