# 分层与模块依赖规范

| 项目 | 内容 |
|---|---|
| 适用范围 | 多模块工作区的模块划分与依赖；每个服务模块内部的目录、分层和装配 |
| 依据 | AGENTS.md §3、§5；设计文档 §7.2、§8；[ADR-0002 微服务架构与多模块工作区](../adr/0002-microservices-in-multi-module-workspace.md)、[ADR-0009 手动依赖注入](../adr/0009-manual-dependency-injection.md) |
| 门禁 | `make lint-arch`（archcheck：模块依赖矩阵）、`make lint-go`（depguard：biz 层依赖）、Go 编译器（`internal` 可见性）、代码评审 |

## 1. 仓库模块

仓库是多模块工作区（`go.work`），每个组件是独立的 Go module，模块路径为 `github.com/linxin2429/Starling/<目录>`。

| 模块 | 内容 | 说明 |
|---|---|---|
| `api` | `proto/iot/<domain>/v1` 契约，`gen/go`（含错误原因枚举的 `Reason()`、`Code()` 辅助方法）、`gen/openapi` 生成代码 | 契约是唯一事实来源，不依赖任何本地模块 |
| `pkg` | 基础设施共享库：app、conf、log、errorx、otelx、grpcx、db、tdx、mq、crypto、egress、clock、idgen 等 | 只放与具体业务无关的基础设施 |
| `protocol` | 设备协议轻量库：alink、topic、tsl、dsl 等 | 供云端、edge-agent、SDK 共用，**禁止引入重型依赖** |
| `sdk/device-go` | Go 设备 SDK | 面向设备侧，依赖越少越好 |
| `services/<svc>` | 19 个微服务，每个一个模块 | 见第 3 节目录结构 |
| `apps/<app>` | `edge-agent`、`simulator`、`iotctl`、`allinone` | `allinone` 把多个服务合并到一个进程 |
| `test` | e2e、integration、load、interop、chaos、spike | 可以依赖任意模块 |
| `tools` | 第三方开发工具 + 自研工具（archcheck、covercheck、protoc-gen-go-errors） | **独立模块，不加入工作区** |

## 2. 模块依赖矩阵

依赖矩阵与 `tools/cmd/archcheck/main.go` 中的 `rules` 完全一致，两处必须同步修改。

| 模块 | 允许依赖的本地模块 |
|---|---|
| `api`、`protocol` | 无 |
| `pkg` | `api` |
| `sdk/*` | `protocol` |
| `services/*` | `api`、`pkg`、`protocol`（**禁止依赖其他服务模块**） |
| `apps/allinone` | `api`、`pkg`、`protocol`、`services/*` |
| `apps/*`（其他） | `api`、`pkg`、`protocol`、`sdk/*` |
| `test` | 任意 |

```mermaid
flowchart BT
  api["api<br/>proto 契约与生成代码"]
  protocol["protocol<br/>设备协议轻量库"]
  pkg["pkg<br/>基础设施共享库"]
  sdk["sdk/device-go"]
  svc["services/*<br/>19 个服务模块"]
  allinone["apps/allinone"]
  apps["apps/edge-agent · simulator · iotctl"]
  test["test"]
  other["其他服务模块"]
  pkg --> api
  sdk --> protocol
  svc --> api
  svc --> pkg
  svc --> protocol
  allinone --> svc
  allinone --> pkg
  apps --> pkg
  apps --> protocol
  apps --> sdk
  test -.->|"可依赖任意模块"| allinone
  svc -.->|"禁止"| other
```

图中省略了部分可传递推出的边（例如 `apps/allinone` 也可以直接依赖 `api`、`protocol`），以上表为准。

### 2.1 archcheck 检查内容

`make lint-arch` 运行 `archcheck -root <仓库根>`，检查以下四项，任一失败即退出非零：

| 检查 | 违规示例输出 |
|---|---|
| 模块间依赖符合依赖矩阵 | `services/command（services 类）: 不允许依赖本地模块 services/device` |
| 每个本地依赖都有指向正确相对路径的 `replace` | `services/device: 本地依赖 github.com/linxin2429/Starling/pkg 缺少 replace 或路径错误（应指向 pkg）` |
| 所有模块的 `go`（以及 `go.work` 声明了 `toolchain` 时的 `toolchain`）与 `go.work` 一致，模块路径等于 `<module root>/<目录>` | `pkg: go 指令须与 go.work 一致（1.27.5）` |
| `tools` 模块没有加入 `go.work` | `tools 模块不得加入 go.work` |

未登记的新模块类别会报 `未在依赖矩阵中登记`，按第 9 节步骤登记后再提交。

### 2.2 模块级约束

- **LAY-01 必须**：每个本地依赖（包括 `go mod tidy` 写入的 `// indirect` 依赖）都在 go.mod 中用 `replace` 指向相对路径。例如服务只直接依赖 `pkg`，也必须为 `api` 写 replace，因为 `pkg` 依赖 `api`。这样 `GOWORK=off` 时模块可以独立 tidy 和构建，Docker 构建也只需拷贝相关模块。
- **LAY-02 必须**：所有模块的 `go` 指令（当前为 `go 1.27.5`，不写 `toolchain` 行）与 `go.work` 一致（[ADR-0024](../adr/0024-go-directive-1-27-3.md)）。
- **LAY-03 必须**：依赖整理只用 `make tidy`（逐模块 `GOWORK=off go mod tidy`，再 `go work sync`）。
- **LAY-04 禁止**：在仓库根目录执行 `go ... ./...`；根目录不是模块。
- **LAY-05 禁止**：把 `tools` 加入 `go.work`：工具的依赖会经最小版本选择（MVS）抬升业务模块的依赖版本。
- **LAY-06 禁止**：服务模块之间互相依赖。服务间只能通过 `api` 中的 gRPC 客户端或事件契约交互（第 7 节）。

## 3. 服务模块目录结构

```text
services/device/                       # 模块 github.com/linxin2429/Starling/services/device
├── go.mod
├── cmd/device/main.go                 # 入口：cli.Execute（pkg/app/cli），提供 serve / migrate / version / probe 子命令
├── server/                            # 公开：组合根，Serve / Migrate 供 cmd 使用，Register 供 apps/allinone 复用
│   └── server.go
├── conf/                              # 公开：配置结构（内嵌 app.Config）、Default()、Validate()
│   └── conf.go
└── internal/
    ├── service/                       # 传输层：gRPC handler、事件消费者；DTO ↔ 领域对象；参数校验
    ├── biz/                           # 领域层：实体、值对象、用例、仓储接口、领域事件、领域错误（errors.go）
    └── data/                          # 数据层：仓储实现、缓存、消息发布（outbox）、外部服务客户端
        ├── migrations/                # goose 迁移脚本（YYYYMMDDHHMMSS_desc.sql，embed 进二进制）
        ├── models.go                  # GORM 模型（手写，显式列名，PG-71）
        └── device.go                  # 仓储实现，按子领域分文件
```

- **LAY-10 必须**：只有 `server/` 与 `conf/` 是公开包；其余代码放在 `internal/` 下，由 Go 编译器保证其他模块无法引用。
- **LAY-11 必须**：同一服务有多个部署单元时（如 connector 的 mqtt/coap/http/tcp、data 的 api/writer、rule 的 eval/sink、video 的 sip/api），仍是一个模块、一个 `cmd/<svc>`，部署单元通过配置区分，在 `server` 中按配置装配不同的组件。
- **LAY-12 推荐**：biz 按子领域分文件（`device.go`、`group.go`、`shadow.go`），每个文件包含实体、仓储接口和用例；service 与 data 按相同子领域命名，便于对照。

## 4. 各层职责

| 层 | 职责 | 必须 | 禁止 |
|---|---|---|---|
| `cmd/<svc>` | 解析命令行，调用 `server` | 只做参数解析和启动 | 业务逻辑、直接构造仓储 |
| `server` | 组合根：创建基础设施连接，按 data → biz → service 顺序构造对象，注册 gRPC/HTTP/消费者/后台任务，登记关闭顺序 | 依赖显式传递；所有资源登记到 `pkg/app` 的生命周期 | 业务逻辑；全局变量；`init()` |
| `conf` | 配置结构、默认值、`Validate()` | 每个字段写注释（用于生成配置文档） | 读取文件或环境变量（由 `pkg/conf` 负责） |
| `internal/service` | 传输层：proto 请求 ↔ 领域对象转换；调用 biz 用例；事件消费者的反序列化、幂等入口 | 只依赖 biz、`api` 生成代码和 `pkg` 中的传输工具 | 直接访问数据库、缓存、消息客户端；跨过 biz 调用 data |
| `internal/biz` | 领域模型、业务规则、用例编排；定义仓储、发布器、外部依赖的接口 | 纯 Go；时间、ID、事务边界都通过接口注入 | 依赖 pgx、GORM、`database/sql`、go-redis、nats、taos、grpc、net/http、生成的 proto 代码 |
| `internal/data` | 实现 biz 定义的接口：PostgreSQL（GORM，ADR-0029）、TDengine、Valkey、outbox、其他服务的 gRPC 客户端、S3 | 把驱动错误翻译成领域错误；返回领域对象 | 业务规则判断；依赖 service 层 |

### 4.1 biz 中的典型接口

```go
// DeviceRepo 设备仓储，由 data 层实现。
type DeviceRepo interface {
    Get(ctx context.Context, tenantID, id uuid.UUID) (*Device, error)
    Create(ctx context.Context, d *Device) error
}

// EventPublisher 发布领域事件；data 层用 outbox 实现，与业务数据在同一事务内写入。
type EventPublisher interface {
    Publish(ctx context.Context, events ...DomainEvent) error
}

// Transactor 声明事务边界；data 层用 pkg/db 实现，fn 内的仓储调用自动加入同一事务。
type Transactor interface {
    InTx(ctx context.Context, fn func(ctx context.Context) error) error
}
```

## 5. 依赖方向

依赖方向固定为 **`service → biz ← data`**；`server` 是唯一同时依赖三层的包。

```mermaid
flowchart LR
  cmd["cmd/&lt;svc&gt;<br/>serve · migrate · version"] --> server["server<br/>组合根"]
  server --> conf["conf"]
  server --> service["internal/service<br/>传输层"]
  server --> biz["internal/biz<br/>领域层"]
  server --> data["internal/data<br/>数据层"]
  service --> biz
  data --> biz
  service -.->|"禁止"| data
  biz -.->|"禁止"| infra["pgx · GORM · go-redis · nats · taos<br/>grpc · net/http · 生成的 proto 代码"]
```

- **LAY-20 必须**：service 只调用 biz 的用例和领域类型；data 只依赖 biz 定义的接口和领域类型。
- **LAY-21 禁止**：biz 依赖任何基础设施客户端、传输层或生成的 proto 代码（depguard `biz-layer` 规则强制）。
- **LAY-22 禁止**：biz 引用封装了基础设施的 `pkg` 包（`pkg/db`、`pkg/tdx`、`pkg/mq`、`pkg/cache`、`pkg/grpcx`、`pkg/httpx`、`pkg/egress` 等）；需要的能力在 biz 中定义接口，由 data 实现。service 层辅助 `pkg/aip`（字段掩码、etag、资源名、编码注册表，依赖 protobuf 与 gRPC）同样禁止。biz 可以使用 `pkg/errorx`、`pkg/clock`、`pkg/idgen`、`pkg/log`、`pkg/principal`、`pkg/listing`（列表查询类型与 filter / order_by 解析）、`pkg/quota`（套餐键与近似计数）这类纯工具包以及 `protocol` 模块；领域错误在 biz 中用 errorx 哨兵声明，reason 与 proto 枚举保持一致（见 [错误码规范](error-codes.md)）。
  - 说明：由 depguard 的 `biz-layer` 规则强制（第 5.1 节）。
- **LAY-23 禁止**：service 直接引用 data（目前由评审保证）。
- **LAY-24 禁止**：任何层引用其他服务的包；`internal` 由编译器保证，模块级由 archcheck 保证。

### 5.1 depguard 规则

| 规则 | 作用文件 | 禁止的包 | 提示 |
|---|---|---|---|
| `biz-layer` | `**/internal/biz/**` | `github.com/jackc/pgx`、`gorm.io`、`database/sql` | 在 data 层实现仓储接口 |
| `biz-layer` | 同上 | `github.com/redis/go-redis` | biz 层禁止依赖缓存客户端 |
| `biz-layer` | 同上 | `github.com/nats-io` | biz 层禁止依赖消息客户端 |
| `biz-layer` | 同上 | `github.com/taosdata` | biz 层禁止依赖 TDengine 驱动 |
| `biz-layer` | 同上 | `google.golang.org/grpc`、`net/http`、`github.com/coder/websocket` | biz 层禁止依赖传输层 |
| `biz-layer` | 同上 | `github.com/linxin2429/Starling/api/gen`、`google.golang.org/protobuf` | 使用领域模型，不使用生成的 proto 代码 |
| `biz-layer` | 同上 | 封装基础设施的 `pkg` 包（见下文） | 定义端口，由 data 层实现（LAY-22） |
| `deprecated-and-archived` | 全部 | `github.com/golang/protobuf`、`github.com/pkg/errors`、`github.com/google/wire`、`io/ioutil`、`math/rand`（精确匹配 v1）、`github.com/sirupsen/logrus`、`go.uber.org/zap` | 见 [依赖管理规范](dependency-management.md) |
| `script-sandbox` | `services/script/**`，`internal/data/sandbox/**` 除外 | `github.com/dop251/goja` | goja 只能在执行子进程中使用（SEC-80） |

`github.com/coder/websocket` 一项与 `script-sandbox` 规则分别由 push、script-runner 的首批实现任务（PU-2、S1）加入 `.golangci.yml`。

`biz-layer` 还禁止 `google.golang.org/protobuf`，以及封装了基础设施的 `pkg` 包：`pkg/db`、`pkg/tdx`、`pkg/mq`、`pkg/cache`、`pkg/grpcx`、`pkg/httpx`、`pkg/egress`、`pkg/crypto`、`pkg/authn`、`pkg/audit`、`pkg/ratelimit`、`pkg/leader`、`pkg/iamclient`、`pkg/dekstore`、`pkg/productclient`、`pkg/oss`、`pkg/lro`、`pkg/aip`、`pkg/session`、`pkg/downlink`、`pkg/deviceclient`、`pkg/latest`、`pkg/scriptclient`、`pkg/usage`（LAY-22，由 depguard 强制：改动记录 0028 起覆盖前面各包，0050 起加入 `pkg/dekstore`，0059 起加入 `pkg/productclient`、`pkg/oss`、`pkg/lro`、`pkg/aip`，0100 起加入 P2 数据面的五个包；`pkg/oss`、`pkg/lro` 与 P2 的五个包可先于包本身登记）。`pkg/listing` 是纯工具包，不在禁止清单中。

## 6. 手动依赖注入

- **LAY-30 必须**：依赖在 `services/<svc>/server` 中手动构造并注入（[ADR-0009](../adr/0009-manual-dependency-injection.md)）。构造顺序：基础设施连接 → data → biz → service → 注册传输与消费者。
- **LAY-31 必须**：构造函数通过参数接收全部必填依赖，返回具体类型；可选项用 functional options。
- **LAY-32 必须**：每个持有资源的对象（连接池、消费者、后台任务）都登记到 `pkg/app` 的生命周期中，关闭顺序与创建顺序相反。资源创建成功后立即 `OnStop` 登记；`app.New` 之后、`Run` 之前装配失败时调用 `(*app.App).Close` 释放（幂等，`Run` 结束后调用为无操作）。
- **LAY-33 禁止**：`init()` 副作用、全局可变状态、服务定位器、反射式 DI 框架（google/wire 已归档并被 depguard 禁止，uber/fx、dig 同样不使用）。

入口与装配示意（`pkg/app`、`pkg/app/cli`、`pkg/grpcx` 已实现，`pkg/db` 等尚在实现，签名以 godoc 为准）：

```go
// cmd/device/main.go
func main() {
    os.Exit(cli.Execute(cli.Spec{
        Name:      "device",
        EnvPrefix: "IOT_DEVICE_",
        Serve:     server.Serve,
        Migrate:   server.Migrate,
    }))
}
```

```go
// Package server 是 device 服务的组合根：cmd/device 通过 Serve 启动，apps/allinone 通过 Register 复用装配逻辑。
package server

// Serve 加载配置、创建应用骨架并运行 device 服务，供 cli.Spec.Serve 使用。
func Serve(ctx context.Context, configFile string) error {
    cfg := conf.Default()
    if err := pkgconf.Load(&cfg, pkgconf.WithOptionalFile(configFile), pkgconf.WithEnvPrefix("IOT_DEVICE_")); err != nil {
        return fmt.Errorf("加载 device 配置: %w", err)
    }
    a, err := app.New(ctx, cfg.App)
    if err != nil {
        return fmt.Errorf("创建应用: %w", err)
    }
    if err := Register(ctx, a, &cfg); err != nil {
        // 装配失败：释放 app.New 创建的资源（追踪导出等）与 Register 已登记的清理（LAY-32）
        return errors.Join(err, a.Close(ctx))
    }
    return a.Run(ctx)
}

// Register 按 data → biz → service 的顺序装配 device 服务，并把组件与清理函数登记到 a。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) error {
    pool, err := db.Open(ctx, cfg.DB)
    if err != nil {
        return fmt.Errorf("连接 device 数据库: %w", err)
    }
    a.OnStop("device-db", func(context.Context) error {
        pool.Close()
        return nil
    })

    // data：实现 biz 定义的接口
    repo := data.NewDeviceRepo(pool, a.Clock())
    outbox := data.NewOutboxPublisher(pool)
    tx := data.NewTransactor(pool)

    // biz：只依赖接口与纯工具
    uc := biz.NewDeviceUsecase(repo, outbox, tx, a.Clock(), idgen.V7{})

    // service：传输层，挂到 grpcx 服务端组件上，由 app 管理生命周期
    srv, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
        Logger:   a.Logger(),
        Registry: a.Metrics(),
        Health:   a.Health(),
        Domain:   "device.iot",
        // Verifier、Authorizer、Catalog 由安全基础库与 server 装配提供
    })
    if err != nil {
        return fmt.Errorf("创建 gRPC 服务端: %w", err)
    }
    devicev1.RegisterDeviceServiceServer(srv.GRPC(), service.NewDeviceService(uc))
    a.Add(srv)
    return nil
}
```

`apps/allinone` 只创建一个 `app.App`，按各服务的配置依次调用多个服务的 `server.Register`。

## 7. 跨服务交互

- **LAY-40 必须**：服务之间只通过两种方式交互：`api` 模块生成的 gRPC 客户端，或 `api/proto/iot/event/v1` 定义的事件契约（经 NATS 传输，见 [消息规范](messaging-nats.md)）。
- **LAY-41 禁止**：访问其他服务的数据库、表、Valkey key 或 S3 前缀。数据单一归属：每张表、每类 key 只有一个写入方；Valkey 中其他服务的数据只能通过 `pkg/session`（会话注册表，读取方为 command、processor）、`pkg/latest`（设备最新值，读取方为 data-api 与 P3 的 rule）、`pkg/usage`（connector 连接与 processor 日累计，读取方为 data-writer）等只读封装访问。压测工具对 TDengine 的只读核对是受控例外，见 TD-54。
- **LAY-42 必须**：调用其他服务的 gRPC 客户端放在 data 层，实现 biz 定义的接口（例如 command 的 biz 定义 `DeviceDirectory`，data 用 device 服务的 gRPC 客户端实现）。
- **LAY-43 必须**：热路径（设备消息处理链路）不做同步跨服务调用，改用本地读模型 + 领域事件失效（架构原则 3）。受控例外只有以下两种：
  - processor 调用 script-runner 的批量 decode / encode，P3 的 rule 使用专池 transform，command 只调用 `EncodeRaw`（透传下行编码，包括请求路径的首次下发，以及 `command-status` / `command-timer` 补发时的重新编码）（已接受的 ADR-0012 约定 1：脚本只能在 script-runner 执行）。command 侧依赖不可用（平台侧故障、超时或按池熔断打开）时，同步调用置 FAILED 并返回 `UNAVAILABLE`，异步指令首次下发时保持 CREATED，由终结扫描重新投递；已在离线队列中的保持 QUEUED，由 `retry` 定时器重新投递，不得静默丢弃；按池与按租户的熔断由 command 侧的 `pkg/scriptclient` 承担；
  - processor、command 调用 scheduler 的 `ScheduleTimers` / `CancelTimers`（ADR-0040：登记是 ack 上游消息之前的同步提交点）。

  例外调用必须同时满足：带 deadline（LAY-44）；按批调用（script-runner 1～256 条，scheduler 1～500 条）；按版本或内容幂等，可以安全重试（script-runner 的调用只调用一次，不经 `pkg/grpcx` 重试，以免把造成进程退出的请求发到同池其他副本，重试在消息层完成）；依赖不可用时的处理在服务设计中写明（退避、降级、暂停拉取或转存隔离重试），不得静默丢弃；script-runner 的调用（按池与按租户）与 processor 对 scheduler 的调用配熔断，超时（`DEADLINE_EXCEEDED`）与熔断打开按依赖不可用处理。新增例外必须写 ADR 并登记到本条。

  P3 的 rule-eval 在 EVENTS 求值时按本地版本目录、已同步范围和预取值判断。不得逐条同步查询 IAM、设备范围、TDengine 或其他服务。脚本转换使用独立池，单次至多 16 项，草稿取单样例。定时意图、派发、回执和持久化后的命令重试由有界的后台任务复核，禁止占用设备输入处理槽或持有跨 RPC 的数据库事务。command 处理规则来源的上线与重试提示时，先保存或确认可恢复意图，再由派发任务在实际写出前取一次许可。见 [P3 接入设计](../design/p3-integration.md) §6～§7。
- **LAY-44 必须**：跨服务调用设置 deadline；只有幂等调用才自动重试；非关键依赖配熔断（gobreaker）并定义降级行为。
- **LAY-45 推荐**：多个服务需要的通用能力下沉到 `pkg`（基础设施）或 `protocol`（设备协议）；禁止在服务之间复制粘贴代码，也禁止把某个服务的业务逻辑放进 `pkg`。

```mermaid
flowchart LR
  subgraph cmdsvc["services/command"]
    cbiz["biz<br/>DeviceDirectory 接口"]
    cdata["data<br/>device gRPC 客户端"]
    cdata --> cbiz
  end
  subgraph devsvc["services/device"]
    dsvc["service<br/>DeviceService"]
  end
  cdata -->|"gRPC（api 生成客户端）"| dsvc
  devsvc -.->|"领域事件 dom.device.*"| bus[["NATS JetStream"]]
  bus -.->|"消费并更新本地读模型"| cmdsvc
```

## 8. 其他模块的约束

| 模块 | 约束 |
|---|---|
| `api` | 只放 proto 与生成代码；生成代码入库并做漂移检查；不依赖任何本地模块 |
| `pkg` | 只放与业务无关的基础设施；每个包有清晰的 godoc；覆盖率 ≥ 80% |
| `protocol` | 只依赖标准库和极少量轻量库；禁止引入 grpc、pgx、nats 等重型依赖；覆盖率 ≥ 80% |
| `sdk/device-go` | 只依赖 `protocol`；第三方依赖需特别评审（设备侧体积与兼容性）；覆盖率 ≥ 80% |
| `apps/*` | 遵循与服务相同的分层思想；`allinone` 只做装配，不写业务逻辑 |
| `test` | 可依赖任意模块；e2e 与集成测试使用 build tag（见 [测试规范](testing.md)） |
| `tools` | 独立模块；新增工具见 [依赖管理规范](dependency-management.md) |

## 9. 新增模块步骤

1. 创建目录与 go.mod，模块路径为 `github.com/linxin2429/Starling/<目录>`，`go`、`toolchain` 与 `go.work` 一致。
2. 加入工作区：`go work use ./services/<svc>`。
3. 在依赖矩阵登记：属于已有类别（如 `services/*`、`apps/*`）时无需改动；新类别必须同时修改 `tools/cmd/archcheck/main.go` 的 `rules` 和本文第 2 节。
4. 声明本地依赖，并为每个本地依赖（含间接依赖）写 `replace` 相对路径。
5. 执行 `make tidy`，再执行 `make lint-arch`，确认通过。
6. 在本次改动记录中写明新增模块及其依赖。

服务模块 go.mod 示例：

```text
module github.com/linxin2429/Starling/services/device

go 1.27.5

require (
    github.com/linxin2429/Starling/api v0.0.0-00010101000000-000000000000
    github.com/linxin2429/Starling/pkg v0.0.0-00010101000000-000000000000
    github.com/linxin2429/Starling/protocol v0.0.0-00010101000000-000000000000
)

replace (
    github.com/linxin2429/Starling/api => ../../api
    github.com/linxin2429/Starling/pkg => ../../pkg
    github.com/linxin2429/Starling/protocol => ../../protocol
)
```

## 10. 门禁汇总

| 规则 | 检查方式 |
|---|---|
| 模块依赖矩阵、replace、版本一致、tools 不入工作区 | `make lint-arch`（archcheck） |
| biz 不依赖基础设施与传输层（第三方库部分） | `make lint-go`（depguard `biz-layer`） |
| 不引用其他服务的 `internal` | Go 编译器 |
| service 不依赖 data、biz 不依赖基础设施类 `pkg` 包、手动 DI | 代码评审（[代码评审清单](code-review-checklist.md)） |
