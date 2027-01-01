# Go 编码规范

| 项目 | 内容 |
|---|---|
| 适用范围 | 仓库内全部 Go 代码：`api`（生成代码除外）、`pkg`、`protocol`、`sdk/*`、`services/*`、`apps/*`、`test`、`tools` |
| 依据 | AGENTS.md §5；设计文档 §7.1；Uber Go Style Guide、Google Go Style Guide、Effective Go、Go Code Review Comments |
| 门禁 | `make fmt`、`make lint`（golangci-lint 零告警）、lefthook pre-commit（gofumpt）、代码评审 |
| 相关 | [分层规范](layering.md)、[错误码规范](error-codes.md)、[日志规范](logging.md)、[测试规范](testing.md)、[ADR-0009 手动依赖注入](../adr/0009-manual-dependency-injection.md)、[ADR-0010 UUIDv7 标识符](../adr/0010-uuidv7-identifiers.md) |

本文中的「必须 / 禁止」是硬性要求，评审可以直接据此拒绝合入；「推荐」是默认做法，偏离时需要在代码注释或改动记录中说明理由。每条规则带编号（如 GO-21），评审意见引用编号即可。

## 1. 基准与工具

- **GO-01 必须**：遵循 Uber Go Style Guide 与 Google Go Style Guide；二者冲突时以 Google 风格为准，本文另有规定时以本文为准。
- **GO-02 必须**：代码用 gofumpt + goimports 格式化。执行 `make fmt`（逐模块调用 `golangci-lint fmt`），不要手工调整格式。
- **GO-03 必须**：`make lint` 零告警。golangci-lint 配置是唯一事实来源，修改 `.golangci.yml` 必须在改动记录中写明理由（见文件头注释）。
- **GO-04 必须**：在模块目录内执行 Go 命令。仓库根目录不是模块，禁止在根目录执行 `go test ./...`、`go build ./...` 等命令，统一用 Makefile 目标（它会覆盖工作区全部模块）。

格式化细节：

| 工具 | 配置要点 | 效果 |
|---|---|---|
| gofumpt | 比 gofmt 更严格；`extra.group-params: true` | 相邻同类型参数合并：`func f(a, b string)` |
| gofumpt | `extra.clothe-returns: true` | 禁止裸 return，具名返回值也要显式写出 `return n, err` |
| goimports | `local-prefixes: github.com/linxin2429/Starling` | import 分三组：标准库、第三方、本仓库 |

> 已知差异：lefthook 的 pre-commit 当前执行 `gofumpt -l -extra`，布尔形式的 `-extra` 会开启 gofumpt v0.12 的全部 extra 规则（含 `balance_calls`：多行调用的右括号独占一行），比 `.golangci.yml` 多一条。在钩子修正为 `-extra=group_params,clothe_returns` 之前，若钩子报告某文件未格式化而 `make fmt` 无变化，请按 gofumpt 提示把多行调用的右括号放到单独一行。

import 分组示例：

```go
import (
    "context"
    "fmt"

    "github.com/google/uuid"
    "golang.org/x/sync/errgroup"

    "github.com/linxin2429/Starling/pkg/errorx"
    "github.com/linxin2429/Starling/services/device/internal/biz"
)
```

## 2. 命名

- **GO-10 必须**：包名为简短的小写单词，不含下划线和大写；禁止 `util`、`utils`、`common`、`helper`、`base`、`misc` 这类无意义包名，按职责命名（`clock`、`idgen`、`egress`）。
- **GO-11 必须**：导出标识符使用 MixedCaps；缩略词整体大小写一致：`ID`、`URL`、`HTTP`、`JSON`、`UUID`、`SQL`、`API`、`TSL`、`MQTT`、`ACL`、`DSL`、`OTA`（revive `var-naming` 检查常见缩略词）。

  | 正确 | 错误 |
  |---|---|
  | `DeviceID`、`tenantID`、`ParseURL`、`HTTPClient` | `DeviceId`、`tenantId`、`ParseUrl`、`HttpClient` |

- **GO-12 必须**：标识符不重复包名：`device.New`、`clock.Fake`，而不是 `device.NewDevice`、`clock.FakeClock`（构造多个类型时可用 `device.NewRepo`）。
- **GO-13 必须**：接收者名用类型名的 1～2 个字母缩写，同一类型的所有方法保持一致；禁止 `this`、`self`（revive `receiver-naming`）。
- **GO-14 必须**：错误变量以 `Err` 开头（`ErrNotFound`），错误类型以 `Error` 结尾（`ValidationError`）（revive `error-naming`）。
- **GO-15 必须**：`time.Duration` 类型的变量不得带单位后缀（`timeout` 而非 `timeoutSecs`，revive `time-naming`）；非 Duration 的数值必须在名字里带单位（`maxPayloadBytes`、`ttlSeconds`）。
- **GO-16 禁止**：用 `Get` 前缀命名取值方法（`Name()` 而非 `GetName()`）；生成的 proto 代码除外。
- **GO-17 禁止**：遮蔽内建标识符（`len`、`cap`、`new`、`error`、`string` 等，revive `redefines-builtin-id`）。
- **GO-18 推荐**：单方法接口用 `-er` 结尾（`Publisher`、`Clock`）；布尔变量用 `is/has/can/should` 前缀或形容词（`enabled`）。
- **GO-19 推荐**：文件名用小写 snake_case（`device_repo.go`），一个文件围绕一个主要类型；测试文件与被测文件同名加 `_test.go`。

## 3. 注释与文档

- **GO-20 必须**：注释用中文，标识符、代码、协议字段保持英文。
- **GO-21 必须**：所有导出符号（类型、函数、方法、常量、变量）都要写文档注释，且**以标识符名开头**，否则 revive `exported` 会报错：

  ```go
  // DeviceRepo 定义设备仓储，由 data 层实现。
  type DeviceRepo interface {
      // Get 按 ID 读取设备；不存在时返回 ErrDeviceNotFound。
      Get(ctx context.Context, tenantID, id uuid.UUID) (*Device, error)
  }
  ```

- **GO-22 必须**：每个包有且只有一处包注释，放在 `doc.go`，以 `// Package <名字>` 开头（revive `package-comments`）。
- **GO-23 必须**：注释说明「为什么」和约束（并发安全性、单位、取值范围、副作用、错误语义），不复述代码。
- **GO-24 必须**：TODO 写成 `// TODO(负责人): 说明`，并在改动记录「遗留问题」中登记；禁止无主 TODO。
- **GO-25 必须**：废弃的导出符号用标准格式标注：`// Deprecated: 使用 NewClient 代替。`
- **GO-26 推荐**：注释中的英文单词按美式拼写（misspell `locale: US`）。注释同样受 120 列限制（lll）。

## 4. 代码组织与复杂度

- **GO-30 必须**：函数不超过 80 行、60 条语句（funlen，注释行不计）；圈复杂度 ≤ 15（cyclop）；认知复杂度 ≤ 20（gocognit）；行宽 ≤ 120（lll，Tab 按 4 列计）。`_test.go` 豁免这四项。
- **GO-31 必须**：先处理错误和边界条件并尽早返回，正常路径保持最小缩进；`if` 分支以 `return` 结束时不写 `else`（revive `indent-error-flow`、`superfluous-else`）。

  ```go
  // 正确
  dev, err := uc.repo.Get(ctx, tenantID, id)
  if err != nil {
      return nil, err
  }
  if dev.Disabled() {
      return nil, ErrDeviceDisabled.WithMetadata("device_id", id.String())
  }
  return dev, nil

  // 错误：正常路径嵌套在 else 中
  if dev, err := uc.repo.Get(ctx, tenantID, id); err == nil {
      if !dev.Disabled() {
          return dev, nil
      } else {
          return nil, ErrDeviceDisabled
      }
  } else {
      return nil, err
  }
  ```

- **GO-32 必须**：结构体字面量使用字段名初始化；零值可用的类型不写多余的显式初始化（revive `var-declaration`）。
- **GO-33 必须**：可预知长度的切片预分配容量（prealloc）：`out := make([]*Device, 0, len(rows))`。
- **GO-34 必须**：在包边界复制传入或传出的切片和 map，避免调用方修改内部状态（Uber「Copy Slices and Maps at Boundaries」）。
- **GO-35 必须**：用编译期断言确认实现了接口：`var _ biz.DeviceRepo = (*deviceRepo)(nil)`。
- **GO-36 推荐**：接口在使用方定义（biz 定义仓储接口，data 实现）；构造函数接收接口、返回具体类型；不要为了 mock 而在实现方导出接口。
- **GO-37 推荐**：必填依赖作为构造函数的显式参数；可选参数超过 3 个时使用 functional options（`WithTimeout(d)`）。
- **GO-38 推荐**：自定义枚举从 `iota + 1` 开始，或显式定义 `Unknown = 0`；对枚举的 `switch` 必须覆盖全部取值或写 `default`（exhaustive，`default-signifies-exhaustive: true`）。
- **GO-39 禁止**：未经评审使用 `reflect`、`unsafe`、`//go:linkname`；只有在性能剖析证明有必要时才使用。

## 5. 错误处理

完整的错误模型与 reason 约定见 [错误码规范](error-codes.md)，本节只讲编码层面的要求。

- **GO-40 必须**：领域错误使用 `pkg/errorx`，携带错误类别与 reason：reason 先在 proto 的 `<Domain>ErrorReason` 枚举中定义（protoc-gen-go-errors 生成 `Reason()`、`Code()`），biz 再用 errorx 构造函数声明同名的包级哨兵错误（`var ErrDeviceNotFound = errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")`），返回时用 `WithMetadata` 等方法生成副本。详见 [错误码规范](error-codes.md)。
- **GO-41 必须**：向上返回底层错误时用 `%w` 包装并补充上下文；上下文写「动作 + 对象」，不以标点或换行结尾，英文不首字母大写（revive `error-strings`、`errorf`）：

  ```go
  // 正确
  if err := tx.Commit(ctx); err != nil {
      return fmt.Errorf("提交设备 %s 的事务: %w", id, err)
  }

  // 错误：丢失原始错误链，且以句号结尾
  if err := tx.Commit(ctx); err != nil {
      return fmt.Errorf("提交事务失败：%v。", err)
  }
  ```

- **GO-42 必须**：判断错误用 `errors.Is` / `errors.As`（或 `errorx.Is`），禁止用 `==`、类型断言或比较 `err.Error()` 字符串（errorlint）。
- **GO-43 禁止**：吞错。返回的 `error` 必须处理或继续返回；确实可以忽略时显式写 `_ =` 并注释原因。类型断言必须使用 `v, ok :=` 形式（errcheck `check-type-assertions: true`）。
- **GO-44 禁止**：`err != nil` 时返回 `nil` 错误（nilerr），以及 `return nil, nil` 表示「未找到」——未找到用领域错误表达。
- **GO-45 必须**：只在边界（gRPC/HTTP handler 拦截器、消息消费者、后台任务入口）记录一次错误日志；中间层只包装、不记录，禁止「记录后又返回」。
- **GO-46 必须**：data 层把驱动错误翻译成领域错误后再返回给 biz：如 `gorm.ErrRecordNotFound`（`Take` 未找到）/ `pgx.ErrNoRows` → `NotFound` 类 reason、唯一约束冲突（SQLSTATE 23505）→ `AlreadyExists` 类 reason。biz 不感知驱动错误类型。
- **GO-47 禁止**：在 biz、data、service 中 `panic` 处理可预期的错误。`panic` 只用于程序员错误（不可能的状态），`Must*` 函数只允许在 `main` 与 `server` 装配阶段使用。gRPC/HTTP 拦截器与 `pkg/app` 组件边界负责 `recover` 并转换为 `INTERNAL`。
  - 门禁：forbidigo 拦截 `services/*/internal/biz/` 非测试代码中的 `panic`（消息标签 `[GO-47]`）；data、service 中的 `panic` 由评审保证。
- **GO-48 必须**：写入类资源的 `Close`/`Flush`/`Commit` 错误必须检查（例如写文件、上传 S3 的 writer）；只读资源的 `defer x.Close()` 可以忽略错误（golangci 预设 `std-error-handling` 已豁免）。

## 6. context

- **GO-50 必须**：`context.Context` 作为第一个参数，命名为 `ctx`（revive `context-as-argument`）；禁止把 ctx 存进结构体字段。
- **GO-51 必须**：请求链路上把收到的 ctx 一路传下去，禁止在链路中途用 `context.Background()` 或 `context.TODO()` 重新开始（contextcheck）。允许的例外：`main`、测试、明确脱离请求生命周期的后台组件入口（需注释说明）。
- **GO-52 必须**：HTTP 请求用 `http.NewRequestWithContext`，数据库、网络调用使用带 ctx 的 API（noctx）。
- **GO-53 必须**：context value 只存放请求范围的数据（principal、tenant、request_id、trace），key 使用未导出的自定义类型（revive `context-keys-type`），并由所属包提供存取函数；禁止用 ctx 传递可选参数或依赖。

  平台已提供的存取函数：调用主体用 `principal.WithPrincipal` / `principal.From`（`pkg/principal`），请求级日志字段用 `log.WithFields`（`pkg/log`）。新增 context 值时按同样的方式实现：

  ```go
  type traceTagKey struct{}

  // WithTraceTag 把排障标记放入 ctx。
  func WithTraceTag(ctx context.Context, tag string) context.Context {
      return context.WithValue(ctx, traceTagKey{}, tag)
  }

  // TraceTag 从 ctx 读取排障标记。
  func TraceTag(ctx context.Context) (string, bool) {
      v, ok := ctx.Value(traceTagKey{}).(string)
      return v, ok
  }
  ```

- **GO-54 必须**：每个出站调用都有截止时间：gRPC deadline 全链路传递；客户端设置默认超时；循环和阻塞等待中响应 `ctx.Done()`。
- **GO-55 必须**：派生出的 `cancel` 必须调用（`defer cancel()`，govet `lostcancel`）。

## 7. 并发与 goroutine 所有权

- **GO-60 必须**：每个 goroutine 都有明确的所有者和退出路径。所有者负责等待它结束（`errgroup.Group` / `sync.WaitGroup`），退出由 ctx 取消或 channel 关闭驱动。
- **GO-61 必须**：并发任务优先使用 `golang.org/x/sync/errgroup`；需要限制并发度时用 `g.SetLimit(n)`。

  ```go
  // 正确：所有者等待全部子任务，任一失败即取消其余任务
  func (w *Writer) flush(ctx context.Context, batches []Batch) error {
      g, ctx := errgroup.WithContext(ctx)
      g.SetLimit(w.parallelism)
      for _, b := range batches {
          g.Go(func() error {
              return w.write(ctx, b)
          })
      }
      return g.Wait()
  }

  // 错误：无人等待、无退出路径、错误被丢弃
  func (w *Writer) flushAsync(batches []Batch) {
      for _, b := range batches {
          go w.write(context.Background(), b)
      }
  }
  ```

- **GO-62 禁止**：在请求处理函数里 `go f()` 后不管（fire-and-forget）。需要异步执行的工作交给 `pkg/app` 管理的后台组件，或投递到 NATS 任务流。
- **GO-63 必须**：channel 由发送方关闭；带缓冲 channel 的容量只能是 0、1 或有注释说明依据的值（Uber）。
- **GO-64 必须**：互斥锁使用零值、不嵌入结构体、不被复制（govet `copylocks`）；在字段旁注释由哪把锁保护。
- **GO-65 必须**：原子操作使用 `sync/atomic` 的类型化 API（`atomic.Int64`、`atomic.Pointer[T]`）。
- **GO-66 必须**：库代码中启动 goroutine 的函数要在文档注释中说明生命周期，并提供停止方式（`Close` / `Run(ctx)` 返回即停止）。
- **GO-67 必须**：所有测试在 `-race` 下运行（`make test` 已默认开启）；发现数据竞争按缺陷处理，禁止用 `time.Sleep` 掩盖时序问题。
- **GO-68 推荐**：定时与超时使用 `pkg/clock` 提供的 Timer/Ticker，便于测试控制；用完的 Timer 调用 `Stop`。
- **GO-69 推荐**：Go 1.22 起循环变量按迭代分配，不需要再写 `v := v`（copyloopvar 会报告多余的拷贝）。

## 8. 全局状态与 init

- **GO-70 禁止**：全局可变状态。允许的包级变量只有：常量、哨兵错误、初始化后永不修改的查找表、`regexp.MustCompile` 编译的正则。
- **GO-71 禁止**：`init()` 中产生副作用（注册、读环境变量或文件、建立网络连接、解析 flag、启动 goroutine）。依赖关系一律在 `services/<svc>/server` 中手动构造注入（ADR-0009）。
- **GO-72 禁止**：使用 Prometheus 默认注册表（`prometheus.MustRegister`、`promauto` 的全局形式）；指标注册到 `pkg/metrics` 为每个应用创建的 Registry。
- **GO-73 必须**：确需设置的进程级全局（`slog.SetDefault`、`otel.SetTracerProvider`、`otel.SetTextMapPropagator`）只能由 `pkg/app` 在启动流程中设置一次，业务代码不得调用。
- **GO-74 禁止**：业务代码直接读取环境变量（`os.Getenv`）或使用 `flag` 包全局状态；配置统一经 `pkg/conf` 加载后以结构体传入（见 [配置规范](configuration.md)）。
- **GO-75 禁止**：使用 `google/wire`、`uber/fx`、`dig` 等依赖注入框架以及服务定位器模式（`google/wire` 已被 depguard 禁止）。

> 说明：`.golangci.yml` 尚未启用 gochecknoinits、gochecknoglobals，GO-70、GO-71 目前由评审保证；启用这两个 linter 需要单独的改动记录（生成代码与少量合法的包级变量需配置豁免）。

## 9. 时间

- **GO-80 必须**：业务代码通过注入的 `pkg/clock` 获取时间，禁止直接调用 `time.Now()`、`time.Since()`、`time.After()`；测试使用 `clock` 提供的 Fake 推进时间。例外：`pkg/clock` 自身和 `main`。

  ```go
  // 正确
  type Usecase struct {
      repo  DeviceRepo
      clock clock.Clock
  }

  func (uc *Usecase) Touch(ctx context.Context, d *Device) {
      d.LastActiveAt = uc.clock.Now()
  }

  // 错误：测试无法控制时间
  func (uc *Usecase) Touch(ctx context.Context, d *Device) {
      d.LastActiveAt = time.Now()
  }
  ```

  > 门禁：forbidigo 拦截 `services/**`、`apps/**` 非测试代码中的 `time.Now`、`time.Since`、`time.Until`、`time.After`（消息标签 `[GO-80]`）；各模块根下 `cmd/<name>/` 的 main 包（`^(services|apps)/[^/]+/cmd/`）与 `pkg/`（含 `pkg/clock`）不受约束，`internal/cmd` 等普通包不豁免。

- **GO-81 必须**：时间在内存、存储和传输中一律使用 UTC；数据库用 `timestamptz`；API 用 RFC 3339（`google.protobuf.Timestamp`）；时序数据点用毫秒时间戳。
- **GO-82 必须**：时长使用 `time.Duration`，配置中写成 `"5s"`、`"500ms"` 这样的字符串；禁止用裸整数表示时长。
- **GO-83 必须**：租户时区只用于展示和日界计算（cron、按日聚合的 INTERVAL offset）；`main` 包引入 `_ "time/tzdata"`，保证 distroless 镜像内 `time.LoadLocation` 可用（revive `blank-imports` 只允许在 main 和测试包中使用空白导入）。

## 10. ID

- **GO-90 必须**：实体 ID 与消息 mid 一律使用 UUIDv7，通过注入的 `pkg/idgen` 生成；禁止直接调用 `uuid.New()`（v4）或自增序列（ADR-0010）。
- **GO-91 必须**：领域模型中 ID 的类型为 `uuid.UUID`，只在 API、事件、日志边界转成字符串；TDengine 子表名使用 `pkg/idgen` 提供的 32 位十六进制紧凑形式。
- **GO-92 禁止**：把 ID 当作秘密或访问凭证使用；对象级权限必须单独校验（BOLA）。UUIDv7 含创建时间，排序语义以 `created_at` 为准。

## 11. 其他编码约定

- **GO-100 禁止**：`fmt.Print*`、标准库 `log`、内建 `print/println`（forbidigo）。业务日志用 `pkg/log`；命令行工具输出用 `fmt.Fprint*` 写入显式的 `io.Writer`。`apps/iotctl`、`apps/simulator` 豁免这几条打印规则，`test`、`tools` 豁免全部 forbidigo 规则，但同样推荐写入显式 Writer。
- **GO-101 禁止**：`math/rand`（v1）、`io/ioutil`、`github.com/pkg/errors`、`github.com/golang/protobuf`、logrus、zap（depguard）。非安全场景的随机数用 `math/rand/v2`，安全场景用 `crypto/rand`。
- **GO-102 必须**：HTTP 响应体必须关闭（bodyclose）；`sql.Rows` 必须关闭并检查 `rows.Err()`（sqlclosecheck、rowserrcheck）。
- **GO-103 必须**：出站 HTTP/TCP 请求一律经过 `pkg/egress`，禁止直接用 `http.DefaultClient` 或自建 `http.Client` / `http.Transport` 访问租户提供的地址（见 [安全规范](security.md) SEC-02，门禁规则见该条）。
- **GO-104 必须**：gosec 告警按安全缺陷处理：文件权限用 `0o600`/`0o750`，禁止用 MD5/SHA-1 做安全用途，禁止拼接 SQL 与命令。
- **GO-105 推荐**：字符串拼接用 `strings.Builder`，数值转字符串用 `strconv` 而非 `fmt.Sprint`；热路径避免不必要的分配（gocritic performance 标签）。
- **GO-106 推荐**：泛型用于消除真实的重复（集合工具、类型安全的缓存），不要为了「通用」而引入类型参数。
- **GO-107 推荐**：未使用的参数改名为 `_`（revive `unused-parameter`）；没有调用方使用的返回值或参数应删除（unparam）。

## 12. golangci-lint 规则说明

配置文件为 `.golangci.yml`（golangci-lint v2）。默认执行时限为 10 分钟，GitHub Actions 中 `make lint-go` 的全工作区分析使用 15 分钟，作业总时限仍为 30 分钟（[0381](../0381-ci-workspace-lint.md)）。`modules-download-mode: readonly` 要求依赖已在 go.sum 中，`tests: true` 和 `build-tags: [integration, e2e, spike]` 让各类测试同样受检。`max-issues-per-linter: 0`、`max-same-issues: 0` 表示报告全部问题。

### 12.1 启用的 linter

| 类别 | linter | 作用 | 本仓库配置 |
|---|---|---|---|
| 正确性 | bodyclose | HTTP 响应体未关闭 | 默认 |
| 正确性 | contextcheck | 调用链中没有传递 ctx | 默认 |
| 正确性 | errcheck | 未检查的错误 | `check-type-assertions: true` |
| 正确性 | errorlint | 错误比较与包装方式不当 | 默认 |
| 正确性 | exhaustive | 枚举 switch 未覆盖全部取值 | `default-signifies-exhaustive: true` |
| 正确性 | govet | 编译器级可疑代码 | `enable-all`，禁用 `fieldalignment`、`shadow` |
| 正确性 | ineffassign | 无效赋值 | 默认 |
| 正确性 | nilerr | 有错误却返回 nil | 默认 |
| 正确性 | noctx | 未带 ctx 的网络与数据库调用 | 默认 |
| 正确性 | rowserrcheck | 未检查 `rows.Err()` | 默认 |
| 正确性 | sqlclosecheck | `Rows`/`Stmt` 未关闭 | 默认 |
| 正确性 | staticcheck | 静态分析（含 gosimple、stylecheck） | 默认 |
| 正确性 | unused | 未使用的代码 | 默认 |
| 安全 | gosec | 安全问题 | 默认；`_test.go` 豁免 |
| 风格与质量 | copyloopvar | 多余的循环变量拷贝 | 默认 |
| 风格与质量 | gocritic | 诊断、风格、性能问题 | 启用 `diagnostic`、`style`、`performance` 标签；禁用 `whyNoLint`、`unnamedResult`、`hugeParam` |
| 风格与质量 | misspell | 英文拼写 | `locale: US` |
| 风格与质量 | nolintlint | `//nolint` 指令是否规范 | `require-explanation`、`require-specific` |
| 风格与质量 | prealloc | 可预分配的切片 | 默认 |
| 风格与质量 | revive | 风格规则集 | 只启用下表列出的 20 条 |
| 风格与质量 | unparam | 未使用的参数与恒定返回值 | `_test.go` 豁免 |
| 复杂度 | cyclop | 圈复杂度 | `max-complexity: 15` |
| 复杂度 | funlen | 函数长度 | `lines: 80`、`statements: 60`、`ignore-comments: true` |
| 复杂度 | gocognit | 认知复杂度 | `min-complexity: 20`（超过 20 报告） |
| 复杂度 | lll | 行宽 | `line-length: 120`、`tab-width: 4` |
| 架构 | depguard | 禁止的依赖 | 规则 `biz-layer`、`deprecated-and-archived`，见 [分层规范](layering.md) |
| 架构 | forbidigo | 禁止的调用 | `fmt.Print*`、标准库 `log` 的打印与退出函数、内建 `print/println`；`analyze-types: true` |

revive 启用的规则：`blank-imports`、`context-as-argument`、`context-keys-type`、`error-return`、`error-strings`、`error-naming`、`errorf`、`exported`、`increment-decrement`、`indent-error-flow`、`package-comments`、`receiver-naming`、`redefines-builtin-id`、`superfluous-else`、`time-naming`、`unexported-return`、`unreachable-code`、`unused-parameter`、`var-declaration`、`var-naming`。

### 12.2 格式化器

| 格式化器 | 配置 |
|---|---|
| gofumpt | `extra.group-params: true`、`extra.clothe-returns: true` |
| goimports | `local-prefixes: github.com/linxin2429/Starling` |

### 12.3 排除规则

| 范围 | 豁免内容 | 原因 |
|---|---|---|
| 生成代码（`generated: strict`，以及 `gen/`、`third_party/` 路径） | 全部 linter 与格式化器 | 生成代码与第三方 fork 不手改 |
| 预设 `std-error-handling` | 常见的 `Close`、`Flush`、`os.Remove`、打印类调用不检查错误 | 标准库惯用法 |
| `_test.go` | cyclop、errcheck、funlen、gocognit、gosec、lll、unparam | 表驱动测试天然较长，测试数据常含硬编码凭据 |
| `apps/iotctl`、`apps/simulator`、`test`、`tools` | forbidigo | 命令行工具需要向终端输出 |

## 13. nolint 使用规范

- **GO-110 必须**：写成 `//nolint:<linter>[,<linter>] // <理由>`，必须指明 linter 并写理由（nolintlint `require-specific`、`require-explanation`）；没有实际抑制任何问题的 `//nolint` 也会被 nolintlint 报告。
- **GO-111 必须**：作用范围最小化：放在具体那一行的行尾，禁止用文件级或包级 `//nolint` 关闭整个文件的检查。
- **GO-112 禁止**：用 `//nolint` 绕过以下规则：depguard（架构约束）、业务代码中的 forbidigo、业务错误上的 errcheck。gosec 只有在评审确认不构成风险后才能抑制，并在理由中写明规则编号。
- **GO-113 推荐**：能改代码就不加 `//nolint`；评审时每一处新增的 `//nolint` 都要被单独确认。

```go
// 正确：指明 linter 与规则号，理由具体
sum := md5.Sum(firmware) //nolint:gosec // G401：设备协议约定用 MD5 校验固件完整性，安全性由平台签名保证

// 错误：未指明 linter、没有理由
sum := md5.Sum(firmware) //nolint

// 错误：用 nolint 绕过架构约束
import "github.com/jackc/pgx/v5" //nolint:depguard // 临时
```

## 14. 门禁汇总

| 规则 | 自动检查 | 时机 |
|---|---|---|
| 格式（GO-02） | gofumpt、goimports | pre-commit（gofumpt）、`make lint` |
| lint（GO-03 及大部分条目） | golangci-lint | `make lint`、`make ci`、CI |
| 竞态（GO-67） | `go test -race` | `make test`、CI |
| 依赖与分层（GO-75、GO-101） | depguard、archcheck | `make lint` |
| 时间注入、goroutine 所有权、错误只记一次（GO-45、GO-60、GO-80） | 暂无自动检查 | 代码评审（见 [代码评审清单](code-review-checklist.md)） |
