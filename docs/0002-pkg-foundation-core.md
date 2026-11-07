# 0002 pkg 核心基础库：应用骨架、配置、日志、错误、可观测性

| 项目 | 内容 |
|---|---|
| 编号 | 0002 |
| 日期 | 2026-11-07 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 设计文档 §5.12、§7.1–7.6；ADR-0009（手动 DI）、ADR-0010（UUIDv7）、ADR-0011（可观测性） |

## 一、计划

### 1.1 背景与目标

所有服务都要共用同一套启动与运行骨架，包括配置加载、结构化日志、统一错误模型、追踪与指标、健康检查和优雅退出。只有先把这套骨架定下来，后续的数据访问、消息、安全基础库（0003 之后的记录）以及 19 个服务才能按统一方式编写。

### 1.2 范围

**做**（`pkg` 模块）：

| 包 | 职责 |
|---|---|
| `buildinfo` | 版本信息，构建时通过 ldflags 注入 |
| `clock` | 可注入时钟，包含测试用 Fake |
| `idgen` | UUIDv7 生成与解析，以及 TDengine 表名使用的紧凑十六进制形式 |
| `errorx` | 领域错误模型：Code + Reason + Message + Metadata + Cause、HTTP 状态映射、中英文消息目录。**不依赖 gRPC**，biz 层可直接使用 |
| `log` | slog JSON 日志，含固定字段，并从 context 自动注入 trace_id 等字段；支持脱敏与动态级别 |
| `conf` | koanf 配置加载：YAML、环境变量 `IOT_<SVC>_` 前缀（`__` 表示嵌套）、`*_FILE` 读取 secret 文件；加载后执行校验 |
| `health` | 存活与就绪检查注册表，检查带超时 |
| `metrics` | 每个应用独立的 Prometheus Registry，支持 exemplar（关联 trace_id） |
| `otelx` | OpenTelemetry 追踪初始化：OTLP gRPC 导出、父级采样 + 比例采样、W3C TraceContext/Baggage 传播 |
| `app` | 应用骨架：组件生命周期（Run/OnStop）、信号处理、优雅退出、管理端口（/healthz、/readyz、/metrics、/buildinfo、可选 pprof） |

**不做**：

- gRPC/HTTP 拦截器（放在 API 契约那份记录里实现，因为它依赖 api 模块的注解）
- 数据访问、消息、安全相关的包（另起记录）

### 1.3 方案要点

```mermaid
flowchart TB
  main["cmd/&lt;svc&gt;/main.go"] --> conf["conf.Load<br/>YAML + ENV + *_FILE"]
  conf --> app["app.New"]
  app --> log["log.New（slog JSON + 上下文字段）"]
  app --> otel["otelx.Setup（OTLP traces）"]
  app --> met["metrics.NewRegistry"]
  app --> admin["管理端口<br/>/healthz /readyz /metrics /buildinfo"]
  app --> comps["业务组件 Run(ctx)<br/>gRPC / HTTP / 消费者 / 定时任务"]
  sig["SIGTERM"] --> drain["就绪置为 false → 等待摘流 → 取消 ctx → 组件退出 → OnStop 逆序清理"]
```

**优雅退出时序**

```mermaid
sequenceDiagram
  participant K as K8s / 运维
  participant A as app.Run
  participant C as 组件
  participant R as 清理栈
  K->>A: SIGTERM
  A->>A: readiness=false
  A->>A: 等待 drainDelay（默认 5s，供 LB 摘流）
  A->>C: 取消 ctx
  C-->>A: Run 返回（各自完成在途请求）
  A->>R: OnStop 逆序执行（关闭连接池等）
  A-->>K: 进程退出（超时则强制退出并记录）
```

**errorx 与传输层解耦**

- errorx 自行定义一套 `Code` 枚举，与 gRPC 规范码一一对应。
- 与 gRPC status 之间的转换放在 `pkg/grpcx` 中完成。
- 这样 biz 层引用 errorx 不会违反分层规则（depguard 禁止 biz 依赖 grpc）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 后续所有服务都基于本骨架构建 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 确立配置的约定：环境变量命名、secret 文件读取、管理端口 |

### 1.5 风险与回滚

- **风险**：骨架接口一旦被大量服务依赖，再改动的成本会很高。
- **应对**：接口保持最小化，先在技术验证和 P1 服务中试用；需要调整时走新的改动记录，并同步修改所有调用方。

### 1.6 验证方式

- `make lint` 零告警。
- `make test`：-race 测试通过，`pkg` 覆盖率 ≥ 80%（`make cover-check`）。
- 示例：在 `test/spike` 中用 app 骨架启动一个最小进程，验证以下三点：
  - `/healthz`、`/readyz`、`/metrics` 可访问；
  - 收到 SIGTERM 后能优雅退出；
  - 日志中带有 trace_id。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/buildinfo/` | 版本信息（ldflags 注入的 Version / Commit / BuildTime，以及 Go 版本） |
| 新增 | `pkg/clock/` | `Clock` 接口与真实实现；`Fake` 测试时钟，支持推进时间、一次性定时器、周期定时器 |
| 新增 | `pkg/idgen/` | UUIDv7 生成；Parse / Compact / FromCompact / Timestamp；用于测试的确定性 `Sequence` |
| 新增 | `pkg/errorx/` | `Code`（与 google.rpc.Code 一一对应，不依赖 gRPC）、`Error`（不可变，按 Reason 判等）、15 个按类别的构造函数、`From` 归一化、`Catalog` 多语言消息、`ParseAcceptLanguage` |
| 新增 | `pkg/log/` | slog JSON/text 日志器 + `contextHandler`（trace_id、span_id、请求级字段固定在顶层，不受 WithGroup 影响）、`WithFields` / `Into` / `From` / `Err`、`Secret` / `Mask` 脱敏 |
| 新增 | `pkg/conf/` | koanf 加载：结构体默认值 → YAML → `IOT_<SVC>_` 环境变量（`__` 表示嵌套）→ `*_FILE` secret；支持 Duration 和逗号分隔切片；加载后执行 `Validator` 校验 |
| 新增 | `pkg/health/` | 存活 / 就绪注册表：手动就绪标志、并行检查、单项超时、结果短时缓存 |
| 新增 | `pkg/metrics/` | 进程级独立 Registry（含 Go、进程与 `iot_build_info` 指标）、OpenMetrics 处理器、trace_id exemplar（`ObserveCtx` / `AddCtx`） |
| 新增 | `pkg/otelx/` | OTLP gRPC 追踪导出、ParentBased + 比例采样、W3C TraceContext + Baggage 传播；禁用时仍保留上下文透传 |
| 新增 | `pkg/app/` | 应用骨架：`Component` 生命周期、`OnStop` 逆序清理、信号处理、摘流等待、退出超时；管理端口提供 `/healthz` `/readyz` `/metrics` `/buildinfo` `/loglevel`（GET/PUT），可选 `/debug/pprof` |
| 新增 | `pkg/app/cli/` | 统一命令行：`serve` / `migrate` / `version`；`-c` 指定配置文件，或由 `<前缀>CONFIG` 环境变量指定 |
| 修改 | `pkg/go.mod`、`pkg/go.sum` | 新增依赖：google/uuid、koanf v2（yaml/file/env/confmap）、mapstructure v2、OpenTelemetry 1.47（sdk、otlptracegrpc、semconv v1.43.0）、client_golang 1.25、x/sync、cobra、testify |

全部 11 个包都配有单元测试，合计约 3.5k 行（含测试）。

### 2.2 与计划的偏差

- **验证方式改为单元测试覆盖**：计划中「在 `test/spike` 用最小进程验证 /healthz、优雅退出、trace_id」的部分，改为由 `pkg/app` 和 `pkg/log` 的单元测试直接覆盖：
  - 真实 HTTP 管理端口的各端点；
  - 用真实 SIGUSR1 信号触发优雅退出；
  - 日志中带有 trace_id。

  在真实进程中验证这条链路，放到后续技术验证（spike）记录中进行。
- **修复两处问题**：
  1. 摘流期间如果组件提前退出，原实现会重复读取 `groupDone`，导致一直等到超时。已修复，并补了 `TestComponentExitDuringDrain`。
  2. `contextHandler` 在 `WithGroup` 后会把 trace_id 收进分组，与规范冲突（trace_id 必须在顶层）。改为由 handler 自行折叠分组，并补了测试断言。

### 2.3 验证结果

- `make lint`：api / pkg / protocol / sdk / test / tools 全部 0 issues；`lint-arch` 通过。
- `make test`：`go test -race -shuffle=on` 全部通过；`TestRealSignal*`、`TestRunLifecycle*` 以 `-count=3` 重复执行均稳定通过。
- `make cover-check`：`pkg/` 覆盖率 97.41%（要求 ≥ 80%）。各包分别为：

  | 包 | 覆盖率 |
  |---|---|
  | app | 94.9% |
  | app/cli | 89.5% |
  | buildinfo | 100% |
  | clock | 100% |
  | conf | 98.2% |
  | errorx | 100% |
  | health | 100% |
  | idgen | 96.9% |
  | log | 97.8% |
  | metrics | 100% |
  | otelx | 93.3% |

### 2.4 遗留问题与后续事项

- gRPC / HTTP 拦截器与错误映射（errorx ↔ status / ErrorInfo）放到 API 契约那份记录中实现。
- 日志采样（高频路径）尚未实现，待接入层与 processor 有实际需要时再补。
