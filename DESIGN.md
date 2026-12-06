# srv 设计

> 状态：首版生命周期 API。[trans 接入文档](https://github.com/luminyra/trans#readme)
> 日期：2026-12-06

## 1. 定位和依赖

`github.com/luminyra/srv` 是独立发布的 Go 生命周期库。`srv.App` 负责按顺序启动进程内组件、发布就绪状态、回滚启动失败的步骤，并在总时限内有序关闭。应用在 `main` 中装配组件，注册顺序即依赖顺序。

`srv` 在使用端定义生命周期接口，方法签名只用标准库类型，任意组件都能通过 Go 的隐式接口接入。`trans.Endpoint` 无需适配即可注册，`ioc.Container.Close` 可以直接作为清理函数。核心模块只依赖标准库和 Luminyra 自有库，不引入第三方 Go 库。目前唯一的自有依赖是 `conc`：`Run` 用 `conc.NewSingleflight(runCtx)` 按检查名合并并发的依赖检查，检查的生命周期直接由 run context 控制。`trans`、`ioc` 和 `sl` 在应用层组合，srv 的 go.mod 不引入它们。

```text
srv/
├── go.mod           github.com/luminyra/srv
├── DESIGN.md
├── doc.go
├── lifecycle.go     Endpoint 等契约，Serve、Drain、Cleanup、Hook、Together
├── app.go           App：启动、回滚入口和运行监视
├── shutdown.go      回滚与关闭共用的分阶段预算和强制关闭
├── health.go        依赖检查、/readyz 和 /livez 处理器
├── readiness.go     组件就绪通知及其关闭预算
├── http.go          HTTPServer：把 *http.Server 包装成 Endpoint，并暴露监听地址
├── signal.go        SignalContext
└── error.go         Error 和 Phase
```

## 2. 使用方式

应用在 `main` 中用 [sl](https://github.com/luminyra/sl) 配置日志处理器，并通过
`srv.Config.Logger` 注入。下面的示例用同一个 logger 记录生命周期事件和应用退出错误。

```go
func main() {
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()

	c := ioc.New()
	// ……注册 provider，并在启动前显式解析关键依赖，使 Close 和 Check 能覆盖它们。

	grpcEndpoint := trans.NewEndpoint(":9090", opts)
	gw := grpcEndpoint.Gateway()
	// ……gw.Register(...)

	logger := slog.New(sl.NewFormatHandler(
		slog.NewJSONHandler(os.Stdout, nil),
		sl.Redact("password", "token", "authorization"),
		sl.FormatErrors(),
	))
	mux := http.NewServeMux()
	app := srv.New(srv.Config{
		DrainDelay:      5 * time.Second,
		ShutdownTimeout: 30 * time.Second,
		Logger:          logger,
	})
	mux.Handle("/", gw)
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())

	app.Add(
		srv.Cleanup("ioc", c.Close),                 // 共享资源：最先注册，最后释放
		srv.Serve("grpc", grpcEndpoint),             // 被调用方
		srv.Together(                                // 同一阶段，并行关闭
			srv.Drain("gateway", gw),
			srv.Serve("http", srv.HTTP(":8080", &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second})),
		),
	)
	app.Check("ioc", func(ctx context.Context) error {
		return errors.Join(slices.Collect(maps.Values(c.Check(ctx)))...)
	})
	if err := app.Run(ctx); err != nil {
		logger.Error("service stopped", "err", err)
		os.Exit(1)
	}
}
```

## 3. API

### 契约

```go
// Endpoint 是一个接收外部请求的服务端。
type Endpoint interface {
	Start(ctx context.Context) error    // 返回时已完成监听或等价初始化；失败时自行释放本步资源
	Wait() error                        // 阻塞到服务结束；被 Shutdown 或 Close 结束时返回 nil
	Shutdown(ctx context.Context) error // 停止接收新工作，等待在途工作；ctx 到期时返回
}
```

组件还可以实现两个可选方法，`srv` 用类型断言识别：

| 方法 | 用途 |
| --- | --- |
| `Close() error` | 强制关闭。`Shutdown` 失败时调用（阶段时限到达或提前返回错误），释放持有的连接。 |
| `SetReady(bool)` | 接收生命周期就绪状态，例如 `trans.Endpoint` 据此更新 gRPC 健康服务。 |

### 组件

`App.Add` 接收按依赖顺序排列的组件：被依赖的在前，依赖它的在后。启动按这个顺序进行，关闭按逆序进行，因此调用方先退出，被调用方后退出，在途调用在预算内仍能完成。`Add` 可多次调用，顺序累加；`Run` 开始后再调用 `Add` 会 panic。

| 构造函数 | 启动时 | 关闭时 |
| --- | --- | --- |
| `Serve(name string, e Endpoint)` | 调用 `Start`，随后监视 `Wait` | `Start` 成功时才关闭：调用 `Shutdown`，失败时调用 `Close`，再等待 `Wait` 返回 |
| `Drain(name string, d interface{ Shutdown(context.Context) error })` | 无动作，`Add` 成功后由 App 接管 | 调用 `Shutdown`，失败时调用 `Close`（如有），即使启动未到达该阶段 |
| `Cleanup(name string, fn func(context.Context) error)` | 无动作，`Add` 成功后由 App 接管资源清理 | 调用 `fn`，即使启动未到达该阶段 |
| `Hook(name string, start, stop func(context.Context) error)` | 调用 `start`，例如预热或数据迁移 | 调用 `stop`，可为 nil |
| `Together(components ...Component)` | 成员按书写顺序依次启动 | 成员组成一个阶段，并行关闭 |

`name` 在一个 `App` 内必须唯一且非空，否则 `Add` panic。名称出现在日志和错误中。`Serve`、`Drain` 传入 nil、`Cleanup` 传入 nil 函数时立即 panic。

`Drain` 和 `Cleanup` 用于已经初始化的资源，注册即移交所有权；`Serve` 和 `Hook` 是启动步骤，只有启动成功的才会被关闭。

### App

```go
type Config struct {
	DrainDelay      time.Duration // 撤下就绪后、开始关闭前的等待，供负载均衡器摘流量。默认 0
	ShutdownTimeout time.Duration // 关闭的总预算，包括 DrainDelay。默认 30 秒
	StageReserve    time.Duration // 为之后各阶段保留的目标时间，预算不足时缩短。默认 1 秒
	CheckTimeout    time.Duration // 单次依赖检查的上限。默认 2 秒
	CheckInterval   time.Duration // 大于 0 时周期性检查依赖并把结果并入 SetReady。默认 0
	Logger          *slog.Logger  // 阶段日志。nil 使用 slog.Default()
}

func New(cfg Config) *App
func (a *App) Add(components ...Component)
func (a *App) Check(name string, fn func(context.Context) error) // 规则同 Add：空名、重名、nil、Run 之后都 panic
func (a *App) Run(ctx context.Context) error // 只能调用一次
func (a *App) Stop()                         // 触发关闭，可重复调用，不等待
func (a *App) Ready() bool                   // 只看生命周期，不跑检查，可并发读取
func (a *App) Probe(ctx context.Context) error // Ready 加上依赖检查；ReadyHandler 的程序化形式
func (a *App) ReadyHandler() http.Handler

func LiveHandler() http.Handler // 不依赖 App

// CheckError 是单项检查的失败，Probe 用 errors.Join 汇总多个。
type CheckError struct {
	Name string
	Err  error
}
```

### HTTP 和信号

```go
// HTTP 在 Start 时监听 addr，然后在后台运行 s.Serve（s.TLSConfig 非空时为 ServeTLS）。
// addr 为空时依次回退到 s.Addr、":http" 或 ":https"，参数顺序与 net/http 和 trans.NewEndpoint 一致。
// Wait 把 http.ErrServerClosed 视为正常结束。Shutdown 和 Close 对应 s 的同名方法。
func HTTP(addr string, s *http.Server) *HTTPServer
func (e *HTTPServer) Addr() net.Addr // Start 成功后为实际监听地址，之前为 nil

// SignalContext 在收到 SIGINT 或 SIGTERM 时取消返回的 context，context.Cause 指明信号。
// 关闭期间再次收到信号，进程立即以 128+信号值退出（SIGINT 为 130，SIGTERM 为 143）。
func SignalContext(parent context.Context) (context.Context, context.CancelFunc)
```

### 错误

```go
type Phase string

const (
	PhaseStart    Phase = "start"    // Start、Hook 的 start 失败
	PhaseRun      Phase = "run"      // 端点在关闭前退出
	PhaseShutdown Phase = "shutdown" // 撤下就绪超时，或关闭、清理失败或超时
	PhaseClose    Phase = "close"    // 强制关闭失败或超时
)

type Error struct {
	Component string
	Phase     Phase
	Err       error // 端点在关闭前以 nil 退出时为 ErrExited
}

var ErrExited = errors.New("srv: endpoint exited")
var ErrNotReady = errors.New("srv: not ready")
```

`Error` 实现 `Unwrap`，可用 `errors.AsType[*srv.Error]` 取出组件和阶段，用 `errors.Is` 判断原因。多个错误用 `errors.Join` 汇总。

## 4. 行为

### 启动与回滚

1. `Run` 开始时就绪状态为假，按注册顺序逐个启动组件。`Together` 中的成员也依次启动，以便错误能准确归属。
2. 每个组件启动成功后进入已启动列表。某一步失败时，`Run` 不再启动后续组件，按逆序关闭已启动的组件，并关闭所有已注册的 `Drain` 和 `Cleanup`，包括启动未到达的阶段。返回启动错误和回滚错误的汇总。回滚使用与正常关闭相同的预算和规则，只是跳过 `DrainDelay`。
3. 全部组件启动成功后，就绪状态变为真。`CheckInterval` 为 0 时立即对实现了 `SetReady` 的组件调用 `SetReady(true)`；大于 0 时先跑一轮依赖检查，把结果作为首次通知，避免依赖已失败时 gRPC 健康服务短暂报告 `SERVING`。
4. 启动期间 `ctx` 被取消或调用了 `Stop`，当前步骤收到已取消的 context，随后进入回滚，包括调用 `Run` 时 context 已取消或此前已经调用 `Stop` 的情况。`Run` 返回 `nil` 加上回滚错误（如有），被中断步骤返回的错误以 Debug 级别记录。

### 运行

每个 `Serve` 组件的 `Wait` 由一个 goroutine 监视。以下任一情况进入关闭：

- `ctx` 被取消，或调用了 `Stop`；
- 任一端点的 `Wait` 在关闭开始前返回。返回值为 nil 时记作 `ErrExited`，这个错误以 `PhaseRun` 出现在最终结果中。

### 有序关闭

关闭只执行一次，后续的停止请求复用同一次关闭。关闭使用 `context.WithoutCancel(ctx)` 派生的独立 context，总时限为 `ShutdownTimeout`。

1. 就绪状态变为假，向实现了 `SetReady` 的组件发送最终的 `false`。这一步与后续阶段共用 `ShutdownTimeout`，等待时间取 `StageReserve` 和剩余预算按关闭阶段数加一均分的较小值。到期未完成时记录对应组件的 `PhaseShutdown` 超时，再按剩余预算等待 `DrainDelay` 并继续关闭。
2. 按注册的逆序逐个关闭阶段。一个普通组件是一个阶段，一个 `Together` 是一个阶段，其成员并行关闭，彼此的失败互不影响。
3. `ShutdownTimeout` 是硬性总时限，包含摘流量、优雅关闭、强制关闭和等待 `Wait`。每个阶段开始时，为当前和后续阶段各计一份预算。如果当前阶段可能需要强制关闭或等待 `Wait`，再为这两项合计一份。每份保留时间取 `StageReserve` 和剩余预算均分值中的较小值。当前阶段的优雅关闭可使用扣除其余份额后的全部预算。快的阶段没用完的时间自动留给后面的阶段。
4. `Shutdown` 失败时，无论是优雅关闭时限到达还是提前返回错误，`srv` 记录 `PhaseShutdown` 错误并调用组件的 `Close`（如有），避免端点仍在运行。强制关闭与等待 `Wait` 共用预留的份额，并受同一个截止时间限制。若 `Close` 到期仍阻塞，记录以 `context.DeadlineExceeded` 为原因的 `PhaseClose` 错误并继续后续清理。到达总时限后，剩余清理以已到期的 context 发起，不再等待阻塞操作返回。
5. 所有阶段结束后，`Run` 返回运行期错误与关闭错误的汇总。正常停止且关闭全部成功时返回 `nil`。

并行关闭不使用 `conc.Group`：它在首个错误时取消共享 context，而关闭要求每个参与者都完成自己的收尾。

### 就绪与健康

- `Ready` 只反映生命周期：全部组件启动后为真，关闭开始后为假。
- `Probe` 在 `Ready` 为假时返回 `ErrNotReady`。否则并行运行所有检查，返回 `*CheckError` 的汇总。每个已注册检查最多有一个在途调用，多方探测通过 `conc.Singleflight` 共享本次执行的结果和截止时间。检查回调收到的 context 派生自 run context，`Stop` 会取消正在运行的检查并阻止新检查开始。检查回调 panic 时记为该项失败，不会使进程崩溃。调用方取消只结束自身等待。检查本身受 `CheckTimeout` 和 App 停止信号约束，若回调超时后仍在执行，保持该项失败，直到回调返回后才允许重试。
- `ReadyHandler` 调用 `Probe`：成功返回 200 和 `ok`；生命周期未就绪时返回 503 和 `not ready`；检查失败时返回 503，正文只列出失败的检查名称，不含错误详情。`LiveHandler` 在进程能处理请求时始终返回 200，关闭期间也不例外，避免平台在收尾时重启进程。
- `CheckInterval` 大于 0 时，`App` 在就绪时和运行期周期性调用 `Probe`，并把结果作为 `SetReady` 的参数传给组件，使 gRPC 健康服务也反映依赖状态。默认只推送生命周期状态。同一组件的通知串行执行，待处理队列只保留最新状态。关闭时排入的 `false` 是最后一次通知，已阻塞的回调可能在关闭等待结束后才返回。
- `ioc.Container.Check` 只检查已构建的对象，需要检查的关键依赖应在 `Run` 之前显式解析。

### 日志

`App` 在每次阶段切换时记录一条日志：启动和关闭各组件（Debug），就绪、开始关闭和关闭完成（Info），组件错误（Error）。组件日志带 `component` 和 `phase` 属性，应用级日志不带空的 `component`。

## 5. 部署

关闭总预算要小于平台的终止宽限期，并留出余量。在 Kubernetes 中，`DrainDelay` 让端点控制器有时间把 Pod 从 Service 中移除，`DrainDelay` 加上 `ShutdownTimeout` 的其余部分应小于 `terminationGracePeriodSeconds`（默认 30 秒）。[Kubernetes Pod 终止流程](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#pod-termination)

## 6. 首版验收

以假端点、假参与者和 `testing/synctest` 的虚拟时钟独立验证。

| 场景 | 验收条件 |
| --- | --- |
| 逐个启动 | 最后一个组件启动成功之前，`Ready` 始终为假，`SetReady(true)` 未被调用。 |
| 中途启动失败 | 已启动的组件逆序关闭，其余启动步骤不执行，所有已注册的 `Drain` 和 `Cleanup` 仍按阶段逆序执行。错误是 `*Error`，带失败组件和 `PhaseStart`。 |
| 运行期意外退出 | 就绪撤下，其他组件有序关闭。返回值包含该组件的 `PhaseRun` 错误，nil 退出记为 `ErrExited`。 |
| 正常关停 | 先 `SetReady(false)`，等待 `DrainDelay`，再逆序关闭，最后执行 `Cleanup`。全部成功时返回 `nil`。 |
| 并行阶段 | `Together` 的成员同时收到 `Shutdown`，一个失败不影响其他成员。 |
| 重复停止和清理失败 | 多次 `Stop` 和 ctx 取消只触发一次关闭。单项失败后其余清理继续，返回所有错误。 |
| 关闭超时 | ctx 取消后关闭仍有完整预算。阶段到期时调用 `Close`。预算不足时缩短阶段保留时间，总耗时受 `ShutdownTimeout` 限制。`Close` 阻塞时记录 `PhaseClose` 超时并继续后续清理。 |
| 就绪通知超时 | `SetReady` 阻塞时记录超时，其他组件仍撤下就绪，清理继续执行。 |
| 就绪检查 | 检查受 `CheckTimeout` 限制，同一项最多一个在途调用。`ReadyHandler` 的 503 正文不含错误详情，`LiveHandler` 关闭期间仍返回 200。 |
| HTTP 适配 | 端口占用时 `Start` 返回错误；`Start` 后 `Addr` 返回实际地址；`Shutdown` 后 `Wait` 返回 nil。 |
| trans 接入 | 以与 `trans.Endpoint` 方法集相同的假端点验证可直接注册，`SetReady` 收到状态变化。真实组合放在文档示例中，srv 的 go.mod 不引入 trans。 |

手写代码沿用 Luminyra 的质量标准：格式、模块依赖、`go vet` 和 `-race -shuffle=on` 检查，覆盖率 95% 以上，时间相关逻辑用 `testing/synctest` 验证，每个导出符号都有文档注释。
