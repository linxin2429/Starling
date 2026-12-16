# Starling

Starling 是面向百万级在线设备的 IoT 云平台**后端**，采用 Go 微服务架构，覆盖多协议设备接入、物模型、设备管理、时序数据、指令与 Jobs、规则与告警、OTA、资产、边缘和视频等能力。本仓库不含前端，但 API 完整，可直接对接控制台。名字取自椋鸟（starling）：成千上万只椋鸟各自只响应身边少数同伴，就能汇成整齐的鸟群，正如海量设备经事件驱动形成协调一致的整体。

- **代码组织**：多模块工作区（`go.work`），模块路径为 `github.com/linxin2429/Starling/<目录>`
- **Go 版本**：1.27（全仓 `go 1.27.5`；本机版本较低时 `GOTOOLCHAIN=auto` 自动下载，ADR-0024）
- **容量基线**：100 万设备连接、峰值 10 万 msg/s，可水平扩展到千万级
- **当前阶段**：P0 工程基座与技术验证已完成总验收（[0019](docs/0019-p0-acceptance.md)），待仓库所有者确认遗留事项后进入 P1

> 仓库级工作约定见 [AGENTS.md](AGENTS.md)。它同时适用于人类贡献者和 AI 编码代理，优先级高于 `docs/standards/` 和其他文档。

## 架构总览

```mermaid
flowchart TB
  subgraph clients["调用方与设备"]
    direction LR
    UI["控制台 / 开放 API / 第三方"]
    DEV["设备 / 网关 / edge-agent"]
    CAM["GB28181 / ONVIF 摄像头"]
  end
  subgraph access["接入层"]
    direction LR
    GW["apigw<br/>REST↔gRPC · 认证 · 限流"]
    PUSH["push<br/>WebSocket / SSE"]
    CONN["connector<br/>mqtt / coap / http / tcp"]
    VSIP["video-sip"]
    ZLM["ZLMediaKit"]
  end
  subgraph mgmt["管理面（gRPC）"]
    SVC["iam · product · device · pki · command · scheduler<br/>rule · alarm · notify · ota · data-api · asset · edge · video"]
  end
  subgraph dataplane["数据面"]
    direction LR
    BUS[["NATS JetStream"]]
    PROC["processor"]
    SCR["script-runner"]
    WR["data-writer"]
    EVAL["rule-eval"]
    SINK["rule-sink（egress）"]
  end
  subgraph storage["存储"]
    direction LR
    PG[("PostgreSQL 17")]
    TD[("TDengine 3.4")]
    VK[("Valkey 8")]
    S3[("S3 兼容存储")]
  end
  subgraph obs["可观测性"]
    direction LR
    OTEL["OTel Collector"]
    LGTM["Prometheus / Thanos · Loki · Tempo<br/>Grafana · Alertmanager"]
  end
  EXT["外部系统"]
  UI -->|HTTPS| GW
  UI -->|WSS| PUSH
  DEV -->|"MQTT · HTTP · CoAP · LwM2M · TCP/UDP"| CONN
  CAM -->|SIP| VSIP
  VSIP --> ZLM
  GW -->|gRPC| SVC
  CONN -->|UPLINK| BUS
  VSIP -->|UPLINK| BUS
  BUS -->|UPLINK| PROC
  PROC <-->|"gRPC 批量"| SCR
  PROC -->|"EVENTS · TRACE"| BUS
  BUS -->|"EVENTS · TRACE"| WR
  BUS -->|EVENTS| EVAL
  BUS -.->|"core 实时订阅"| PUSH
  EVAL -->|"SINK 队列"| SINK
  SINK --> EXT
  SVC -->|"iot.down.{node}"| CONN
  SVC -.->|"outbox → DOMAIN"| BUS
  WR --> TD
  WR --> VK
  SVC --> PG
  SVC --> S3
  dataplane -.->|"OTLP · 指标 · 日志"| OTEL
  OTEL --> LGTM
```

**架构原则**（详见[总体设计](docs/architecture/platform-design.md) §1 与 [ADR 索引](docs/adr/README.md)）

- **契约先行**：proto 和事件 schema 是唯一事实来源。
- **数据单一归属**：每张表、每类 key 只有一个写入方。
- **热路径不做同步跨服务调用**：依靠本地读模型 + 事件失效。
- **投递语义**：至少一次 + 幂等 + 以事件时间为准。
- **存储写入解耦**：每个存储由独立的消费者写入。
- **零信任**：每个服务自行鉴权，数据库开启 RLS 兜底。
- **可观测性内建**：指标、追踪、日志随服务一起交付。

## 核心能力

- **设备接入**：MQTT 3.1.1 / 5.0（TCP / TLS / WS / WSS）、CoAP / DTLS、LwM2M、HTTP、泛化 TCP / UDP；一机一密、一型一密、X.509、子设备代理认证；类 Alink JSON 协议。
- **产品与设备**：品类与模板、版本化物模型（TSL）、设备生命周期、标签与分组、检索 DSL、拓扑、设备影子、远程配置、设备证书（PKI）。
- **数据**：基于 TDengine 的属性 / 事件 / 流水存储；历史、聚合、插值、状态窗口分析；最新值；按 mid 全链路排查；DLQ 查看与重放；异步导出与降采样。
- **指令与任务**：属性读写、同步 / 异步服务调用、离线指令、广播；通用 Jobs 引擎；基于 Jobs 的 OTA（灰度、速率、失败率熔断）。
- **规则与告警**：场景联动、数据转发（HTTP、Kafka、RabbitMQ、MQTT、数据库等）、告警生命周期、拓扑抑制与风暴聚合、值班排班、多渠道通知。
- **平台能力**：多租户（PostgreSQL RLS 兜底）、RBAC 与数据权限、AK/SK、MFA / SSO / LDAP、审计日志、配额与套餐。
- **扩展模块**：资产与空间（资产树、电子围栏、计算指标）、边缘网关与 edge-agent（Modbus / OPC UA、断网续传、安全隧道）、GB28181 / ONVIF 视频。
- **工程能力**：可观测性内建（OpenTelemetry + Prometheus / Thanos + Loki + Tempo + Grafana + Alertmanager）、契约检查、覆盖率门禁、文档与改动记录门禁。

**技术栈**

| 领域 | 选型 |
|---|---|
| 服务框架 | Go 1.27、gRPC、grpc-gateway v2（北向 REST）、protobuf + buf、protovalidate |
| 消息总线 | NATS 2.15（JetStream） |
| 存储 | PostgreSQL 17（按服务分库 + RLS）、TDengine 3.4（时序）、Valkey 8（缓存 / 会话 / 状态）、S3 兼容对象存储 |
| 设备接入 | mochi-mqtt v2（适配层）、go-coap v3 + pion/dtls v3、自研 LwM2M、sipgo（GB28181） |
| 规则与脚本 | expr-lang/expr；goja（仅 script-runner 与 edge-agent） |
| 部署 | Docker Compose（开发 / 演示）、Helm Chart（生产） |

## 仓库结构

```text
Starling/
├── go.work              多模块工作区（列出全部业务模块；tools 不加入）
├── api/                 [模块] Protobuf 契约 proto/iot/<domain>/v1 + 生成代码 gen/go、gen/openapi
├── pkg/                 [模块] 基础设施共享库（app / conf / log / errorx / db / mq / authn / crypto / egress …）
├── protocol/            [模块] 设备协议轻量库（alink / topic / tsl / dsl …），禁止引入重型依赖
├── sdk/device-go/       [模块] Go 设备 SDK
├── services/<svc>/      [模块] 19 个微服务，每个一个模块（规划中，自 P1 起逐个落地）
│   ├── cmd/<svc>/       main 入口（serve / migrate / version 子命令）
│   ├── server/ conf/    公开：装配入口与配置结构（供 allinone 复用）
│   └── internal/        service（传输层）/ biz（领域层）/ data（数据层，含 migrations）
├── apps/<app>/          [模块] iotctl（运维命令行，已落地）/ edge-agent / simulator / allinone（规划中）
├── test/                [模块] e2e / integration / load / interop / chaos / spike
├── tools/               [独立模块，不加入工作区] 第三方开发工具 + 自研 archcheck / covercheck / diffcover / protoc-gen-go-errors
├── deploy/              docker 统一镜像构建、compose 本地全栈、组件与可观测性配置（helm 规划中）
├── configs/             配置样例（规划中）
├── docs/                总体设计、开发规范、ADR、模板、改动记录
├── scripts/             文档校验、改动记录、提交信息检查与工具安装脚本
├── .github/             GitHub Actions 工作流（ci / release）、Dependabot、PR / Issue 模板、CODEOWNERS
└── Makefile             本地开发与 CI 的统一入口（make help）
```

模块之间的依赖受依赖矩阵约束（例如服务模块之间禁止互相依赖、`protocol` 不依赖任何本地模块），由 `make lint-arch`（archcheck）校验。矩阵与新增模块步骤见 [AGENTS.md](AGENTS.md) §3.1 和[分层与模块规范](docs/standards/layering.md)。

## 快速开始

### 环境要求

| 依赖 | 版本 | 用途 |
|---|---|---|
| Go | 本机 ≥ 1.21 即可 | `GOTOOLCHAIN=auto`（默认）时按 `go.work` 自动下载 go1.27.5；国内网络设置 `GOPROXY=https://goproxy.cn,direct` |
| Docker | 含 Compose v2 | Mermaid 渲染校验、testcontainers 集成测试、本地全栈 |
| Node.js | ≥ 20 | `npx` 运行 markdownlint-cli2；没有 Docker 时 Mermaid 校验回退到 npx mermaid-cli |
| git、GNU make、bash | bash ≥ 4 | Makefile 与 `scripts/` 脚本 |

完整说明见[贡献指南](CONTRIBUTING.md)。

### 初始化

```bash
go version   # 在仓库根目录执行，首次会按 go.work 自动下载 go1.27.5
make tools   # 编译全部开发工具到 .cache/tools/bin
make hooks   # 安装 lefthook 提交钩子
make help    # 查看全部 make 目标
```

### 现在可用的命令

| 命令 | 作用 |
|---|---|
| `make fmt` | gofumpt + goimports 格式化 |
| `make lint` | golangci-lint（逐模块）+ buf lint + 模块架构检查 + actionlint + go.mod 整理检查 + [Squawk、Hadolint](docs/ops/deployment-lint.md) |
| `make test` | 单元测试（`-race -shuffle=on`，逐模块）并输出覆盖率 |
| `make cover-check` | 覆盖率门禁：pkg / protocol ≥ 80%，biz ≥ 70% |
| `make cover-diff` | 变更行覆盖率门禁 ≥ 80%（相对 `BASE`，默认 `main`；合并单元与集成测试覆盖率） |
| `make docs-lint` | markdownlint + Mermaid 渲染校验 + 改动记录命名检查 |
| `make ci` | 本地等价 CI 门禁（lint、docs-lint、test、cover-check、cover-diff、secrets），**提交前必跑** |
| `make security` | 漏洞、密钥、许可证检查（CI security job 使用） |
| `make changelog` | git-cliff 生成 CHANGELOG `[Unreleased]` 草稿 |
| `make tidy` / `make modules` | 逐模块 tidy 并同步工作区 / 列出工作区模块 |
| `make next-change-id` / `make changes` | 下一个改动记录编号 / 列出全部改动记录 |
| `make up` / `make smoke` / `make down` | 构建示例服务镜像并启动本地全栈（infra + observability + demo），等待全部 healthy / 冒烟验证 / 停止（另有 `up-infra`、`up-obs`、`docker-demo`、`ps`、`logs`、`clean-data`，见 [本地全栈环境](docs/ops/local-environment.md)） |
| `make verify-obs` | 可观测性关联验证：示例服务 obsdemo 的指标 exemplar → Tempo 追踪 → Loki 日志，以及 Grafana 数据源关联配置（需先 `make up`） |
| `make build` / `make iotctl` | 构建全部服务与应用二进制到 `bin/`（目前为 `iotctl`）/ 只构建 `bin/iotctl` |
| `make docker` | 构建镜像（`SVC=iotctl` / `SVC=obsdemo` 只构建单个；多阶段、distroless nonroot、最小上下文，见 [容器镜像](docs/ops/container-images.md)） |
| `make seed` | 用 iotctl 初始化本地全栈的 TDengine 库并执行种子步骤（需先 `make up`，见 [iotctl](docs/ops/iotctl.md)） |
| `make e2e` | e2e 测试（`test/e2e`，`-tags e2e`；需先 `make up`），当前为 compose 依赖健康冒烟用例与示例服务 REST 用例 |

`make generate`（含 `proto`、`gogen`）也已可执行：`make proto` 生成 api 模块的 Go 代码与 OpenAPI，`make gogen` 在各模块执行 `go generate`（mock 等），`make check-generated` 检查生成代码与 proto 一致。PostgreSQL 数据访问使用手写的 GORM 模型（ADR-0029），没有 SQL 代码生成步骤。

`services/` 下的服务尚未落地：`make build` 目前只产出 `iotctl`，`make docker` 产出 `iotctl` 与 P0 示例服务 `obsdemo`（`test/cmd/obsdemo`，不属于发布物）；种子步骤与 e2e 业务场景随 P1 起的服务逐步补充。

## 文档导航

| 文档 | 内容 |
|---|---|
| [AGENTS.md](AGENTS.md) | 仓库级工作约定（最高优先级）：改动记录、ADR、Mermaid、多模块规则、编码要点、DoD |
| [总体设计](docs/architecture/platform-design.md) | 已批准的设计基线：架构、服务清单、核心设计、工程规范、分阶段实施 |
| [开发规范索引](docs/standards/README.md) | Go 编码、分层、API、错误码、日志、可观测性、数据库、消息、配置、安全、测试、Git、评审、文档、依赖、DoD |
| [ADR 索引](docs/adr/README.md) | 架构决策记录（MADR 4.0，独立编号） |
| [文档模板目录](docs/templates/) | 改动记录、ADR、服务设计文档、告警 runbook |
| 改动记录 `docs/NNNN-*.md` | 每次修改一份；`make changes` 列出全部，`make next-change-id` 获取下一个编号 |
| [贡献指南](CONTRIBUTING.md) | 环境要求、贡献流程、常用命令 |
| [安全策略](SECURITY.md) | 漏洞报告方式与安全实践 |
| [变更日志](CHANGELOG.md) | Keep a Changelog 格式的版本变更 |

规划中的文档目录：`docs/design/`（服务设计）、`docs/protocol/`（设备接入协议）、`docs/api/`（API 参考，计划由 proto 自动生成）、`docs/ops/`（部署、运维、runbook）、`docs/security/`（威胁建模、合规映射、许可证清单）。

## 当前阶段

**P0 工程基座 + 技术验证：已完成总验收**（2026-11-08，[0019 P0 总验收](docs/0019-p0-acceptance.md)）。当前进度以 `docs/` 下编号最大的改动记录为准。

| 改动记录 | 内容 |
|---|---|
| 0001～0005 | 仓库初始化与开发规范、pkg 核心库、API 契约与 RPC 基础、项目交接、worktree 与临时文件约定 |
| 0006 | 本地全栈 compose 环境（依赖组件、可观测性栈、冒烟验证） |
| 0007～0011 | pkg 基础库：db / cache / pagination、tdx、mq（outbox / inbox）/ leader、crypto / authn、authz / egress / ratelimit |
| 0012、0013 | CI 流水线与协作模板、质量门禁加固 |
| 0014 | 设备接入协议规范 v1 |
| 0008、0015～0017 | 四项技术验证（ADR-0019～0022）：TDengine STMT2（与 pkg/tdx 同一记录）、LwM2M 与 Leshan 互通、GB28181 点播、mochi 延迟 PUBACK 与跨节点踢线 |
| 0018 | 统一镜像构建与运维命令行 iotctl |
| 0019 | P0 总验收：可观测性示例服务 obsdemo、`make verify-obs`、验收报告 |

**P0 验收标准**（设计文档 §10）：`make ci` 全绿；依赖全部 healthy；示例服务的指标、追踪、日志能在 Grafana 中关联跳转；四份技术验证报告写入 ADR——均已满足，逐项证据见 0019 的验收报告。进入 P1 前需要仓库所有者确认的事项（LICENSE、安全邮箱、ADR-0019～0023 的接受等）同样列在 0019 中。

```mermaid
gantt
  title 分阶段实施路线图（时长为估算，不是排期承诺）
  dateFormat YYYY-MM-DD
  axisFormat %Y-%m
  section 基座
  P0 工程基座与技术验证 :done, p0, 2026-11-07, 2d
  section 核心链路
  P1 身份与模型 :p1, after p0, 28d
  P2 核心数据链路 :p2, after p1, 42d
  P3 规则 / 告警 / 通知 :p3, after p2, 28d
  P4 设备运维能力 :p4, after p3, 42d
  P5 生产化 :p5, after p4, 28d
  section 扩展模块
  P6 多协议扩展 :p6, after p5, 28d
  P7 资产与空间 :p7, after p6, 21d
  P8 边缘 :p8, after p7, 28d
  P9 视频 :p9, after p8, 35d
  section 发布
  P10 增值与发布 v1.0.0 :p10, after p9, 28d
```

各阶段的范围与验收标准见[总体设计](docs/architecture/platform-design.md) §10。

## 参与贡献

请先阅读[贡献指南](CONTRIBUTING.md)。每次修改都遵循同一流程：新建改动记录（计划）→ 编码 → `make ci` → 补写改动记录（实际改动）→ 按 Conventional Commits 本地提交。**只做本地提交，不推送远端**，除非仓库所有者明确要求。

## 安全

发现安全漏洞请按[安全策略](SECURITY.md)私下报告，不要公开提交 issue。

## 许可证

- 项目自身的许可证**待定**：仓库暂无 LICENSE 文件，确定之前不得对外分发。
- 依赖中的 AGPL 组件（TDengine、Grafana、Loki、Tempo）均以独立服务形式部署、不修改源码，并将登记在许可证清单（`docs/security/`，规划中）。
- Go 依赖的许可证由 `make license-check`（go-licenses，禁止 forbidden / restricted 类）检查；新增依赖须在改动记录中写明理由与许可证，见[依赖管理规范](docs/standards/dependency-management.md)。
