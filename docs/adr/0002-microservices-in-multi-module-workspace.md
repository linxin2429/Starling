---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0002 微服务架构与多模块工作区

## 背景与问题

平台的容量基线是 100 万在线连接、峰值 10 万 msg/s，并能水平扩展到千万级（设计文档 §0）。功能面覆盖设备接入、数据链路、规则告警、OTA、资产、边缘和视频，热点组件（connector、processor、data-writer）与管理面服务的扩缩节奏完全不同。开发方式上，多个 AI 代理与人类贡献者按服务并行开发（设计文档 §10「执行方式」），需要能被工具强制的边界。

设计文档 §0 已确认采用微服务架构；代码组织方面，设计文档 §8 最初设想的是「单仓库、单个 `go.mod`」，开发工具通过 `tool` 指令固定版本。实施 P0 时，仓库所有者要求改为**多模块工作区**，设计文档 §8 已按本 ADR 更新。

问题：服务如何拆分、代码如何组织，才能既让每个服务独立演进和部署，又能在一个仓库里统一治理？

## 决策驱动因素

- 规模与弹性：connector、processor、data-writer 必须能独立水平扩展（HPA，以及 KEDA 按 NATS 积压扩缩）。
- 故障隔离：sink、脚本、存储写入等故障不能扩散到接入主链路。
- 可强制的边界：服务之间只能通过 gRPC 生成客户端或事件契约交互，仅靠约定不够，需要工具和编译器强制。
- 依赖隔离：各服务的第三方依赖（如 sipgo、go-coap、goja）不应互相抬升版本；开发工具的依赖不能污染业务模块。
- 构建效率：`GOWORK=off` 时每个模块可独立 tidy 和构建；镜像构建只拷贝相关模块。
- 小规模部署：开发和小规模私有化场景可以单进程运行。

## 备选方案

- 微服务 + 多模块工作区（`go.work`，每个组件一个 Go module）
- 微服务 + 单仓库单 `go.mod`（设计文档 §8 原方案）
- 模块化单体（单进程，靠包级边界划分）
- 多仓库（每个服务一个仓库）

## 决策结果

选择：「微服务 + 多模块工作区」，因为它同时满足独立扩缩、故障隔离和依赖隔离，并且能用模块依赖图 + archcheck + Go 的 `internal` 可见性规则把服务边界变成编译期和门禁期的硬约束。

落地约定：

1. **服务划分**：19 个服务，见设计文档 §2（apigw、push、iam、product、device、pki、connector、processor、data、command、scheduler、script、rule、alarm、notify、ota、asset、edge、video）。一个服务可以有多个部署单元，例如 connector 按协议分 mqtt / coap / http / tcp，data 分 api / writer，rule 分 eval / sink，video 分 sip / api。
2. **模块划分**：每个组件一个独立 module，模块路径为 `github.com/dengxinlin/iot-platform/<目录>`。

   | 模块 | 内容 |
   |---|---|
   | `api` | Protobuf 契约（`proto/iot/<domain>/v1`）与生成代码（`gen/go`、`gen/openapi`） |
   | `pkg` | 基础设施共享库（app、log、errorx、db、mq、authn、crypto、egress 等） |
   | `protocol` | 设备协议轻量库（alink、topic、tsl、dsl 等），禁止引入重型依赖 |
   | `sdk/device-go` | Go 设备 SDK |
   | `services/<svc>` | 每个服务一个模块：`cmd/<svc>`（serve / migrate / version 子命令）、公开的 `server/` 与 `conf/`、私有的 `internal/{service,biz,data}` |
   | `apps/<app>` | edge-agent、simulator、iotctl、allinone，各一个模块 |
   | `test` | e2e、integration、load、interop、chaos、spike |
   | `tools` | 独立模块，**不加入** `go.work`；第三方开发工具与自研工具（archcheck、covercheck、protoc-gen-go-errors），编译到 `.cache/tools/bin` |

3. **依赖矩阵**（AGENTS.md §3.1，由 `make lint-arch` 中的 archcheck 校验）：`api`、`protocol` 不依赖任何本地模块；`pkg` 只依赖 `api`；`sdk/*` 只依赖 `protocol`；`services/*` 只依赖 `api`、`pkg`、`protocol`，**禁止依赖其他服务模块**；`apps/allinone` 额外可以依赖 `services/*`；其他 `apps/*` 可以依赖 `api`、`pkg`、`protocol`、`sdk/*`；`test` 可以依赖任意模块。
4. **replace 规则**：每个本地依赖都在 `go.mod` 中用 `replace` 指向相对路径，保证 `GOWORK=off` 时模块能独立 tidy 和构建，镜像构建只需拷贝相关模块。
5. **版本一致**：所有模块的 `go` / `toolchain` 指令与 `go.work` 一致（见 ADR-0003）。
6. **依赖整理**：使用 `make tidy`（逐模块执行 `GOWORK=off go mod tidy`，再执行 `go work sync`）；仓库根目录不是模块，不要在根目录执行 `go ... ./...`。
7. **allinone**：通过各服务公开的 `services/<svc>/server` 包在单进程中装配多个服务，用于开发和小规模私有化。

模块依赖关系如下（箭头表示「依赖」）：

```mermaid
flowchart BT
  api["api<br/>proto + 生成代码"]
  protocol["protocol<br/>设备协议轻量库"]
  pkg["pkg<br/>基础设施共享库"]
  sdk["sdk/device-go"]
  svc["services/*<br/>19 个服务模块"]
  allinone["apps/allinone"]
  apps["apps/edge-agent<br/>apps/simulator<br/>apps/iotctl"]
  testmod["test<br/>可依赖任意模块"]
  pkg --> api
  sdk --> protocol
  svc --> api
  svc --> pkg
  svc --> protocol
  allinone --> svc
  allinone --> api
  allinone --> pkg
  allinone --> protocol
  apps --> api
  apps --> pkg
  apps --> protocol
  apps --> sdk
  testmod -.-> svc
  testmod -.-> apps
```

### 影响

**正面**

- 服务边界由三道防线保证：模块依赖矩阵（archcheck）、Go 的 `internal` 可见性规则、服务内 depguard 分层规则。
- 热点服务可独立扩缩和发布，故障域缩小。
- 每个模块有独立的依赖图，升级某个服务的第三方库不会影响其他服务；开发工具的依赖不会经 MVS 抬升业务依赖版本。
- 镜像构建只拷贝目标服务依赖的模块，构建上下文小、缓存命中率高。
- allinone 复用同一套 `server` 装配代码，开发环境不必启动 19 个进程。

**负面**

- `go.mod` 样板较多，每个本地依赖都要写 `replace`。缓解：新增模块按 AGENTS.md §3.1 的四个步骤操作，archcheck 会指出遗漏。
- 依赖整理比单模块复杂，必须使用 `make tidy` 与 `go work sync`；工作区内同一第三方库的版本需要对齐。
- 跨模块重构要同时修改多个 `go.mod`。
- 微服务本身带来分布式复杂度：网络调用、最终一致、运维成本。缓解：契约先行（ADR-0018）、outbox 与幂等（ADR-0008）、可观测性内建（ADR-0011）。

### 确认方式

- `make lint-arch`（archcheck）检查依赖矩阵、`replace` 相对路径、`go` / `toolchain` 版本一致性，以及 tools 模块不在工作区中；该检查包含在 `make lint` 和 `make ci` 中。
- archcheck 遇到未登记的模块目录会报错，强制新增模块时同步更新依赖矩阵和 [layering.md](../standards/layering.md)。
- `.golangci.yml` 的 depguard 规则约束服务内分层（biz 层禁止依赖基础设施包）。

## 各方案优缺点

### 微服务 + 多模块工作区（选中）

- 优点：边界可强制、依赖隔离、独立构建与扩缩。
- 中性：需要额外的工具（archcheck、`make tidy`）维持一致性。
- 缺点：模块管理样板多，初次上手成本较高。

### 微服务 + 单仓库单 go.mod

- 优点：工具链最简单，全仓只有一套依赖版本，`go test ./...` 一条命令即可。
- 缺点：所有服务共享一个依赖图，任何一个服务升级依赖都会影响全部服务；只能靠 `internal` 和 lint 约定服务边界，无法用模块边界强制「服务不得依赖其他服务」；开发工具通过 `tool` 指令进入同一依赖图，会经 MVS 抬升业务依赖版本；镜像构建需要整个仓库作为上下文。
- 否决理由：仓库所有者要求多模块工作区，且上述依赖耦合问题在 19 个服务的规模下不可接受。

### 模块化单体

- 优点：运维最简单，进程内调用没有网络开销。
- 缺点：无法让 connector、processor 等热点组件独立扩展到百万连接；故障隔离差，例如一个租户的脚本耗尽内存就会拖垮整个进程。
- 否决理由：不满足容量与隔离要求。单进程部署诉求由 allinone 满足。

### 多仓库

- 优点：隔离最彻底，权限可以按仓库划分。
- 缺点：proto 契约变更需要跨仓库协同发布；跨服务重构、统一规范和统一门禁都很难推行；CI 重复建设；AI 代理跨仓库工作效率低。
- 否决理由：契约先行和统一治理的成本过高。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §0、§1、§2、§8、§10
- 仓库约定：[AGENTS.md](../../AGENTS.md) §3（仓库结构与模块）
- 规范：[分层与模块依赖规范](../standards/layering.md)、[依赖管理规范](../standards/dependency-management.md)
- 工具：[archcheck 源码](../../tools/cmd/archcheck/main.go)
- 相关 ADR：[ADR-0003 Go 1.27 与自动工具链](0003-go-1-27-toolchain.md)、[ADR-0009 手动依赖注入](0009-manual-dependency-injection.md)、[ADR-0018 grpc-gateway 与 Google AIP](0018-grpc-gateway-and-google-aip.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
