# Starling

Starling 是用 Go 构建的 IoT 云平台后端。设备可通过 MQTT 上报属性和事件、接收指令。应用可经 REST 管理租户、产品、物模型、设备和证书，查询历史数据和最新值，并通过 WebSocket 或 SSE 订阅实时更新。规则引擎能按测点、设备事件或时间条件触发动作，告警与通知服务记录处置过程和送达结果。

- **代码组织** 采用多模块工作区（`go.work`），模块路径为 `github.com/linxin2429/Starling/<目录>`
- **Go 版本** 为 1.27.5，低版本可用 `GOTOOLCHAIN=auto` 自动下载，见 [0079](docs/0079-go-security-patch.md)
- **设计容量目标** 为 100 万设备连接、峰值 10 万 msg/s，扩展目标为千万级连接
- **P1 身份与模型** 已完成本地验收。[0093](docs/0093-p1-completion-handoff.md) 汇总五个服务的验收、待评审项和 P2 接手范围。[0097](docs/0097-p1-schema-compatibility-acceptance.md) 记录数据库滚动升级与全栈复测。已有环境须先核对[计数列升级顺序](docs/ops/p1-counts-upgrade.md)。
- **P2 核心数据链路** 的代码已合并，10 万连接、每秒 1 万条的基线已通过，但阶段验收尚未完成，不能用于生产。[0243](docs/0243-p2-merge-open-verification.md) 列出待验证问题，[0184](docs/0184-p2-acceptance.md) 记录已有结果，[实施计划](docs/0124-p2-implementation-plan.md)列出组件与验收顺序。从 P1 升级前请先阅读[升级手册](docs/ops/p2-upgrade.md)。
- **P3 规则、告警与通知** 包含规则和场景、转发和托管订阅、告警处置、通知、数据分析与导出。功能验证和开放限制见[验收记录](docs/ops/p3-acceptance.md#实际执行结果)。从 P2 升级前先阅读[升级与回退手册](docs/ops/p3-upgrade.md)。本次不含压测、生产放量和真实渠道签收。

> 仓库级工作约定见 [AGENTS.md](AGENTS.md)。它同时适用于人类贡献者和 AI 编码代理，优先级高于 `docs/standards/` 和其他文档。

## 架构总览

下图展示总体设计。本机全栈运行 15 个服务。iam、apigw、product、device、pki 提供管理能力，scheduler、script、connector、processor、command、data、push 承接数据链路，rule、alarm 和 notify 负责自动化处置。两个 connector 实例提供 MQTT 3.1.1 和 5.0 接入。data 的读写、rule 的求值和转发、notify 的接管和外发分别部署，规则脚本使用独立进程池。其他接入协议和扩展模块的实施次序见[路线图](#当前阶段)。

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

## 规划与已实现的能力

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
├── services/<svc>/      [模块] 按服务分模块，服务清单见架构总览
│   ├── cmd/<svc>/       main 入口（serve / migrate / version 子命令）
│   ├── server/ conf/    公开：装配入口与配置结构（供 allinone 复用）
│   └── internal/        service（传输层）/ biz（领域层）/ data（数据层，含 migrations）
├── apps/<app>/          [模块] iotctl（运维命令行）、simulator（设备模拟器），后续计划加入 edge-agent 和 allinone
├── test/                [模块] e2e / integration / load / interop / chaos / spike
├── tools/               [独立模块，不加入工作区] 第三方开发工具 + 自研 archcheck / covercheck / diffcover / errcodes / migrationlint / protoc-gen-go-errors / testcheck
├── deploy/              docker 统一镜像构建、compose 本地全栈、Helm 服务模板、组件与可观测性配置
├── third_party/         上游 fork，mochi-mqtt 通过相对路径 replace 引入
├── configs/             服务本地配置与模拟器场景
├── docs/                总体设计、开发规范、ADR、模板、改动记录
├── scripts/             文档校验、改动记录、提交信息检查与工具安装脚本
├── .github/             GitHub Actions 工作流（ci / release）、Dependabot、PR / Issue 模板、CODEOWNERS
└── Makefile             本地开发与 CI 的统一入口（make help）
```

模块之间的依赖受依赖矩阵约束（例如服务模块之间禁止互相依赖、`protocol` 不依赖任何本地模块），由 `make lint-arch`（archcheck）校验。矩阵与新增模块步骤见[分层与模块规范](docs/standards/layering.md)第 2、9 节。

## 快速开始

### 环境要求

| 依赖 | 版本 | 用途 |
|---|---|---|
| Go | 本机 ≥ 1.21 即可 | `GOTOOLCHAIN=auto`（默认）时按 `go.work` 自动下载 go1.27.5；国内网络设置 `GOPROXY=https://goproxy.cn,direct` |
| Docker | 含 Compose v2 | Mermaid 渲染校验、testcontainers 集成测试、本地全栈 |
| Node.js | ≥ 20 | `npx` 运行 markdownlint-cli2；没有 Docker 时 Mermaid 校验回退到 npx mermaid-cli |
| Java | ≥ 8 | 运行 `make tla`、`make test-tla` 或完整脚本自测 `make test-scripts` 时需要 |
| git、GNU make、bash | bash ≥ 4 | Makefile 与 `scripts/` 脚本 |
| Python 3 | ≥ 3.7 | 集成测试与调度自测，只使用标准库 |

全栈脚本和测试结果核对需要 jq。验证部署模板另需 Helm 4.3.3。完整说明见[贡献指南](CONTRIBUTING.md)。

### 初始化

```bash
go version   # 在仓库根目录执行，首次会按 go.work 自动下载 go1.27.5
make tools   # 编译全部开发工具到 .cache/tools/bin
make hooks   # 安装 lefthook 提交钩子
make help    # 查看全部 make 目标
```

### 本地验收

全量验收使用全新检出和可回收的隔离项目。常规复现按[全栈验收手册](docs/ops/p1-e2e.md#本地复现)准备环境。若本轮还要验证周期聚合、定时器重投或租户灰度，从一开始就按 [P3 完整执行](docs/ops/p3-acceptance.md#完整执行)创建 `starling-p3-check` 项目。已有环境先核对[端口、目录和升级步骤](docs/ops/local-environment.md)，切勿将示例口令和本机密钥带入共享环境。

**全量 `make e2e` 最后会注入截断事件，留下来源证明缺口。** 要求连续上行记录的专项必须在注入前完成。日常开发可单独运行指定用例。

```bash
make up UP_TIMEOUT=600
make partitions
make seed
make smoke
make verify-obs
# 在这里完成本轮获准的 P3 专项，再执行全量验收
make e2e E2E_FLAGS='-p 1 -timeout 30m'
```

默认网关在 `http://127.0.0.1:18082/docs/` 提供 Swagger UI。全量测试包含创建和停用测试租户、导入设备、签发和吊销测试证书等写操作。[全栈验收手册](docs/ops/p1-e2e.md) 给出了重复执行种子和排除跳过用例的复现方法。结束后可用 `make down` 停止本地服务并保留数据卷。

单独验证设备收发可在写入种子后执行 `make e2e E2E_FLAGS='-run ^TestDeviceSDK -v'`。该用例使用[设备 SDK](sdk/device-go/)，在本机栈中完成 MQTT 连接、上报与应答。可运行的 Go 示例见 [example_test.go](sdk/device-go/example_test.go)。

在无业务数据的隔离环境中，按[压测手册](docs/ops/load-test.md)先运行 6 台设备的模拟器冒烟场景，再切换至独立压测环境。故障场景会主动中断服务。生产部署 data-api 前须满足 [ADR-0046 的读端隔离要求](docs/adr/0046-tdengine-reader-write-risk-acceptance.md)。

### 现在可用的命令

| 命令 | 作用 |
|---|---|
| `make fmt` | gofumpt + goimports 格式化 |
| `make lint` | golangci-lint（全部模块）+ buf lint + 模块架构检查 + actionlint + go.mod 整理检查 + [Squawk、Hadolint](docs/ops/deployment-lint.md) |
| `make test` | 单元测试（`-race -shuffle=on`，全部模块）并输出覆盖率 |
| `make test-integration` | 使用真实容器依赖验证数据库、队列及服务交互，输出集成覆盖率 |
| `make lint-helm` | 校验[服务及迁移模板](deploy/helm/starling/README.md)与 Go 配置装配 |
| `make cover-check` | 覆盖率门禁要求 pkg / protocol / sdk ≥ 80%，biz ≥ 70% |
| `make cover-diff` | 变更行覆盖率门禁 ≥ 80%（相对 `BASE`，默认 `main`；合并单元与集成测试覆盖率） |
| `make docs-lint` | 检查 TLA+ 设计与审查依据、Markdown、Mermaid、改动记录命名和代理规则引用 |
| `make tla` | 用 TLC 检查全部设计模型和预期反例，`SPEC=<主题>` 可单独检查一个主题 |
| `make agent-checks` | 按 Git 差异和消息依赖列出检查顺序，不执行检查。只看未提交改动用 `BASE=HEAD`。业务语义仍需人工核对 |
| `make test-focus` | 开发时先跑直接改动包的单测，保留竞态检测。也可用 `PACKAGES='pkg/idgen protocol/tag'` 指定包目录 |
| `make lint-focus` | 开发时只对直接改动的 Go 包运行 golangci-lint。提交钩子对暂存的包执行同样的检查 |
| `make ci-incremental` | 开发时快速复查，允许 Go 复用成功测试和对应覆盖率，不随机打乱顺序。按内容复用 Markdown 和 Mermaid 校验结果。适用范围见[贡献指南](CONTRIBUTING.md) |
| `make ci` | 本地完整检查（lint、docs-lint、test、test-third-party、test-scripts-local、cover-check、cover-diff、secrets），**[最后一轮](AGENTS.md#24-提交与分支)按累计改动执行**。设计模型单独用 `make tla` 验证 |
| `make security` | 漏洞、密钥、许可证检查（CI security job 使用） |
| `make changelog` | git-cliff 生成 CHANGELOG `[Unreleased]` 草稿 |
| `make tidy` / `make modules` | 逐模块 tidy 并同步工作区 / 列出工作区模块 |
| `make next-change-id` / `make changes` | 下一个改动记录编号 / 列出全部改动记录 |
| `make up` / `make smoke` / `make down` | 构建业务服务、iotctl 和示例服务镜像并启动本地全栈（infra + observability + demo），等待全部 healthy / 冒烟验证 / 停止（另有 `up-infra`、`up-obs`、`docker-demo`、`ps`、`logs`、`clean-data`，见 [本地全栈环境](docs/ops/local-environment.md)） |
| `make verify-obs` | 可观测性关联验证：示例服务 obsdemo 的指标 exemplar → Tempo 追踪 → Loki 日志，以及 Grafana 数据源关联配置（需先 `make up`） |
| `make build` / `make iotctl` | 构建全部服务与应用二进制到 `bin/`（15 个服务、`iotctl` 和 `simulator`）/ 只构建 `bin/iotctl` |
| `make docker` | 构建镜像（`SVC=iotctl` / `SVC=obsdemo` 只构建单个；多阶段、distroless nonroot、最小上下文，见 [容器镜像](docs/ops/container-images.md)） |
| `make seed` | 用 iotctl 初始化本地全栈的 TDengine 库并写入演示租户、用户、产品与设备（需先 `make up`，见 [iotctl](docs/ops/iotctl.md)） |
| `make partitions` | 执行 scheduler、rule、alarm、notify 的独立分区维护作业 |
| `make verify-obs-p3` | 按业务链路核对指标、追踪与日志，见[受控验收](docs/ops/p3-acceptance.md#可观测性与收尾) |
| `make e2e` | 在隔离项目中验证 MQTT、脚本、遥测、指令、推送、权限、规则、告警、通知与分析。需先执行 `make up` 和 `make seed`，末项会注入截断事件 |
| `make load SCENARIO=smoke` | 使用日常全栈的演示租户运行模拟器小规模读写核对，清理与切换步骤见[压测手册](docs/ops/load-test.md) |

`make generate`（含 `proto`、`gogen`）也已可执行：`make proto` 生成 api 模块的 Go 代码与 OpenAPI，`make gogen` 在各模块执行 `go generate`（mock 等），`make check-generated` 检查生成代码与 proto 一致。PostgreSQL 数据访问使用手写的 GORM 模型（ADR-0029），没有 SQL 代码生成步骤。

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
| [服务设计](docs/design/) | 各阶段服务和消息总线的设计、时序、模型与容量假设，P2 的跨服务约定见[数据面契约](docs/design/data-plane.md) |
| [反例治理待实施清单](docs/design/counterexample-backlog.md) | 22 条反例对应的实施优先级、待审决策、上线条件和验证缺口，附[原始反例](docs/design/tla/findings.md) |
| [设备 SDK 与模拟器](docs/design/device-sdk.md) | 接入方式、重连、去重、负载场景和数据核对方法 |
| [P3 详细设计](docs/design/p3.md) | [规则](docs/design/rule.md)、[告警](docs/design/alarm.md)、[通知](docs/design/notify.md)及配套能力，[跨服务契约](docs/design/p3-contracts.md)、[部署与容量](docs/design/p3-operations.md)、[验收设计](docs/design/p3-acceptance.md) |
| [P4 详细设计](docs/design/p4.md) | [网关与子设备](docs/design/p4-gateway.md)、[设备凭据](docs/design/p4-credentials.md)、[设备数据与文件](docs/design/p4-device-ops.md)、[数据面](docs/design/p4-dataplane.md)、[Jobs](docs/design/p4-jobs.md)、[OTA](docs/design/ota.md)、[IAM](docs/design/p4-iam.md)、[配额与计量](docs/design/p4-quota.md)、[清理与注销](docs/design/p4-purge.md)，[跨服务契约](docs/design/p4-contracts.md)、[部署与运维](docs/design/p4-operations.md)、[验收设计](docs/design/p4-acceptance.md) |
| [RuleGo 调研](docs/design/rulego-research.md) | P3 规则编排、模板、时间条件、可靠动作与试跑的候选需求，附[复现实验](docs/design/rulego-experiments.md) |
| [规则引擎后续能力规划](docs/design/rule-roadmap.md) | 对照现有实现，列出流式 SQL、复杂事件处理、编排、回测和设备控制等候选需求、优先级与验收样例，尚未排期 |
| [规则引擎新增能力详细设计](docs/design/rule-enhancements.md) | 路线图 01～20 的编排与验证、流式求值、分批控制、证据边界和模型检查，待评审 |
| [设备接入协议](docs/protocol/device-protocol-v1.md) | 协议 v1 和 SDK 约定 |
| [错误码目录](docs/api/error-codes.md) | 生成的错误码与机器可读原因 |
| [运维手册](docs/ops/) | 本地环境、[iotctl](docs/ops/iotctl.md)、告警与处置 |
| [第三方许可证](docs/security/third-party-licenses.md) | 依赖清单、镜像摘要与分发核对方法 |

## 当前阶段

| 阶段 | 已交付内容 | 验收与交接 |
|---|---|---|
| P0 工程基座与技术验证 | 多模块、共享库、CI、Compose、协议规范与四项技术验证 | [0019](docs/0019-p0-acceptance.md)、[0021](docs/0021-p0-completion-handoff.md) |
| P1 身份与模型 | 登录、授权与数据隔离，AK/SK，物模型发布和兼容性检查，设备导入，证书签发与吊销 | [0093](docs/0093-p1-completion-handoff.md) |
| P2 核心数据链路 | MQTT 接入、脚本转换、指令、任务调度、遥测写入与查询、实时推送、设备 SDK、模拟器 | [端到端](docs/0165-p2-e2e.md)、[负载与故障](docs/0166-p2-load.md)、[阶段验收](docs/0184-p2-acceptance.md)、[待验证问题](docs/0243-p2-merge-open-verification.md) |
| P3 规则、告警和通知 | 统一运行时、转发、托管订阅、分级处置、公告与回执、时间窗口分析、降采样和导出 | [功能与边界](docs/ops/p3-acceptance.md)、[部署与回退](docs/ops/p3-upgrade.md)、[模拟器](docs/ops/p3-simulator.md) |

P2 的验收目标为 10 万连接、每秒 1 万条消息持续 30 分钟零丢失。按设备、分钟和报文类型核对持久化结果。另需验证进程中断后的会话回收、重投和死信重放、时序库停机补写与脚本资源隔离。实测条件与结果见上表的专项记录。

P4 设计已确定，尚未实施。范围、实施批次与完成判据见 [P4 详细设计](docs/design/p4.md)。

```mermaid
gantt
  title 分阶段实施路线图（时长为估算，不是排期承诺）
  dateFormat YYYY-MM-DD
  axisFormat %Y-%m
  section 基座
  P0 工程基座与技术验证 :done, p0, 2026-11-07, 2d
  section 核心链路
  P1 身份与模型 :done, p1, 2026-11-08, 2026-12-17
  P2 核心数据链路 :active, p2, after p1, 42d
  P3 规则 / 告警 / 通知 :active, p3, after p2, 28d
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
- TDengine、Grafana、Loki、Tempo 以独立服务部署。AGPL、GPL 组件及内嵌资源的来源和分发材料已登记在[第三方许可证清单](docs/security/third-party-licenses.md)。
- Go 依赖的许可证由 `make license-check`（go-licenses，禁止 forbidden / restricted 类）检查；新增依赖须在改动记录中写明理由与许可证，见[依赖管理规范](docs/standards/dependency-management.md)。
