# 0004 项目交接：当前进度与未完成工作

| 项目 | 内容 |
|---|---|
| 编号 | 0004 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座（进行中，已暂停） |
| 状态 | 已完成 |
| 关联 | 0001、0002、0003；`docs/architecture/platform-design.md`；`AGENTS.md` |

> **本文的进度与待办部分已被 [0021 P0 完成后的交接](0021-p0-completion-handoff.md) 取代**（P0 已于 2026-11-08 完成）；以下内容保留为当时的历史记录。
>
> **接手者请先读**：
>
> 1. `AGENTS.md`：强制规则，包括改动记录、提交方式、Mermaid、多模块约定。
> 2. 本文第三章：完整的进度、未完成清单与注意事项。
> 3. `docs/architecture/platform-design.md`：已批准的总体设计。
>
> 本文是截至 2026-11-08 的完整交接，后续进度以 `docs/` 下编号最大的改动记录为准。

## 一、计划

### 1.1 背景与目标

仓库所有者要求「终止当前的任务，生成一份 handoff 文件，用于任务交接，介绍当前的进度，以及还有哪些工作没有完成，不要有遗漏」。

本次的目标：

- 停止所有在途子任务；
- 清理它们留下的 worktree 与分支；
- 形成一份完整、可直接据以继续开发的交接文档。

### 1.2 范围

- **做**：
  - 停止 4 个在途子代理任务（本地 compose、数据访问库、TDengine 库、消息库），清理残留的 worktree 与分支；
  - 编写本交接文档；
  - 在 `.gitignore` 中忽略 `.claude/worktrees/`；
  - 在 CHANGELOG 中追加条目。
- **不做**：任何功能开发。

### 1.3 方案要点

- 交接内容写在第三章：
  - 所有者的全部决策与要求；
  - 已完成的工作与质量状况；
  - 被终止的任务及其处理结果；
  - 未完成工作的完整清单，包括 P0 剩余任务的详细规格、已知技术债、待确认事项、P1–P10 全部阶段；
  - 环境要点、踩坑记录、继续开发的流程。
- 原先分配给在途 / 计划任务的改动记录编号 0004–0009 一律作废，接手后按 `make next-change-id` 重新取号（见 3.4）。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无 |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | `.gitignore` 新增 `.claude/worktrees/` |

### 1.5 风险与回滚

只涉及文档与忽略规则，没有风险。回滚时删除本文件，并撤销 `.gitignore` 的改动即可。

### 1.6 验证方式

`make docs-lint`、`make ci` 通过；`git status` 干净；不存在残留的 worktree 和分支。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0004-project-handoff.md` | 本交接文档 |
| 修改 | `.gitignore` | 忽略 `.claude/worktrees/`（子代理的 git worktree 目录） |
| 修改 | `CHANGELOG.md` | 追加交接条目 |

**仓库外的操作**：

- 已停止 4 个子代理；
- 已删除残留 worktree `.claude/worktrees/agent-ab455afd890403e64` 及其分支 `worktree-agent-ab455afd890403e64`。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- **在途任务的产出**：
  - 3 个子代理（compose、数据访问库、消息库）被终止时只读过文档，没有任何文件改动，worktree 已自动清理；
  - TDengine 子代理只在 `pkg/go.mod` 中加了一行间接依赖 `github.com/taosdata/driver-go/v3 v3.8.2`，没有其他产出，已整体丢弃（版本信息记录在 3.5.1 C 中）。
- **环境检查**：`docker ps` 无残留容器，`docker volume ls` 无残留卷。
- **门禁**：`make docs-lint`、`make ci` 通过（结果见本次提交）。

### 2.4 遗留问题与后续事项

见第三章。

## 三、交接内容

### 3.1 接手顺序与关键位置

| 顺序 | 位置 | 说明 |
|---|---|---|
| 1 | `AGENTS.md` | 仓库最高优先级约定。`CLAUDE.md` 通过 `@AGENTS.md` 引用它 |
| 2 | 本文 | 进度与待办 |
| 3 | `docs/architecture/platform-design.md` | 已批准的总体设计（§0–§12）。§0、§2、§7.2、§7.7、§8 已按后续决策更新 |
| 4 | `docs/standards/README.md` | 18 篇开发规范的索引，规则有编号（GO-、API-、PG-、MQ- 等） |
| 5 | `docs/adr/README.md` | ADR-0001～0018 的索引。**下一个 ADR 编号是 0019** |
| 6 | `docs/0001`～`0003-*.md` | 已完成任务的计划与实际改动 |
| 仓库外 | `/home/dengxinlin/.claude/plans/parallel-zooming-llama.md` | 最初批准的方案原文。仓库内的设计文档已是更新后的版本，以仓库内为准 |
| 仓库外 | `/home/dengxinlin/.claude/projects/-home-dengxinlin-workspace-iot-platform/memory/` | Claude 会话记忆（决策与工作规则摘要） |

### 3.2 仓库所有者的全部决策与要求（按时间顺序）

| # | 要求 / 决策 | 落地位置 |
|---|---|---|
| 1 | 从 0 到 1 设计功能完整的 IoT 云平台**后端**，Go 实现，组件不限；功能完备、没有遗漏 | 设计文档 §6 功能清单 |
| 2 | 要求可以**实际生产运行** | 设计文档 §3、§9、§11 |
| 3 | 需要符合**大公司开发规范** | `docs/standards/`、`.golangci.yml`、CI 门禁 |
| 4 | 架构：**微服务**；设备接入：**自研 Go 接入网关**（mochi-mqtt v2）；扩展模块**全选**（资产与空间、LwM2M/NB-IoT、边缘网关含 agent、GB28181 视频） | ADR-0002、ADR-0007 |
| 5 | 时序库：先答 VictoriaMetrics，审批时改为 **TDengine**；**文档中所有的图都使用 Mermaid**；**trace / log / metrics 使用业界标准方案**（OTel + Prometheus/Thanos + Loki + Tempo + Grafana + Alertmanager） | ADR-0005、ADR-0011、ADR-0015 |
| 6 | 容量基线**百万级在线**；module 路径 `github.com/dengxinlin/iot-platform`；CI 用 **GitHub Actions** | 设计文档 §0 |
| 7 | **初始化 AGENTS.md**；**每次修改都在 `docs/` 下新建四位编号的文档**（如 `0012-xxx.md`），记录本次改动的计划和实际改动 | AGENTS.md §2.1、`docs/templates/change-record.md` |
| 8 | **使用 go modules，各个模块在不同的 modules 中** | `go.work`、AGENTS.md §3.1、ADR-0002 |
| 9 | **完成一个任务就提交对应的代码**（取代最初「每阶段提交」的约定）；只做本地提交，**不推送** | AGENTS.md §2.4 |
| 10 | git 提交身份：`dengxinlin <dengxinlin@users.noreply.github.com>`（只写入本仓库的 `.git/config`） | 已配置 |
| 11 | 终止当前任务，生成 handoff 文件 | 本文 |

其他隐含约定：

- 只做后端，不做前端；但 API 要完整到可以直接对接控制台。
- 与所有者交流用中文；代码注释用中文，标识符用英文。

### 3.3 已完成工作

**提交历史**（分支 `main`，全部为本地提交，未推送）

| 提交 | 改动记录 | 内容 | 验证 |
|---|---|---|---|
| `b20fa00` | 0001 | AGENTS.md / CLAUDE.md；`go.work` 多模块骨架（api、pkg、protocol、sdk/device-go、test）；独立的 tools 模块（17 个第三方工具 + archcheck + covercheck）；Makefile；golangci-lint v2、markdownlint、lefthook、commitlint 配置；3 个脚本；规范 18 篇；ADR-0001～0018；模板；README / CONTRIBUTING / SECURITY / CHANGELOG；设计文档 | 在独立 worktree 中检出该提交，lint / docs-lint / test 全部通过 |
| `34f1c00` | 0002 | pkg 核心库：app（含 cli）、conf、log、errorx、otelx、metrics、health、clock、idgen、buildinfo | 独立验证通过，pkg 覆盖率 97.41% |
| `0222704` | 0003 | api 模块的 buf 生成链与 api-linter；`iot.common.v1` / `iot.event.v1` / `iot.testing.v1`；`protoc-gen-go-errors`；pkg/grpcx、pkg/httpx、pkg/principal | 独立验证 `make ci` 通过，生成代码无漂移，pkg 覆盖率 94.41% |
| （本次） | 0004 | 交接文档 | 见第二章 |

**当前质量状况**

- `make ci` 全部通过：lint、docs-lint、`-race` 测试、覆盖率门禁、gitleaks。
- 覆盖率：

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
  | grpcx | 88.3% |
  | httpx | 92.6% |
  | principal | 100% |
  | tools / protoc-gen-go-errors | 91.9% |
  | tools / archcheck | 83.8% |
  | tools / covercheck | 78.3% |

**仓库现状**

```text
iot-platform/
├── AGENTS.md  CLAUDE.md  README.md  CONTRIBUTING.md  SECURITY.md  CHANGELOG.md  Makefile
├── .golangci.yml  .markdownlint-cli2.yaml  lefthook.yml  .commitlint.yaml  .editorconfig  .gitattributes  .gitignore
├── go.work  go.work.sum                  # 工作区：api pkg protocol sdk/device-go test（tools 不加入）
├── api/      [模块] buf.yaml buf.gen.yaml buf.lock api-linter.yaml
│             proto/iot/{common,event,testing}/v1/*.proto   gen/go/**（生成，入库）  gen/openapi/**
├── pkg/      [模块] app(+cli) conf log errorx otelx metrics health clock idgen buildinfo principal grpcx httpx
├── protocol/ [模块] 仅 doc.go（空）
├── sdk/device-go/ [模块] 仅 doc.go（空）
├── test/     [模块] 仅 doc.go（空）
├── tools/    [独立模块] go.mod（17 个工具）cmd/{archcheck,covercheck,protoc-gen-go-errors}
├── scripts/  check-mermaid.sh  check-change-record.sh  next-change-id.sh
└── docs/     0001–0004 改动记录  architecture/  standards/(18)  adr/(0001–0018+README)  templates/(4)
```

**已建立的核心机制**（接手后直接复用，不要重复造轮子）

- **应用骨架 `pkg/app`**：
  - `app.New(ctx, cfg)` → `a.OnStop(...)` / `a.Add(components...)` → `a.Run(ctx)`。
  - 组件实现 `Component{Name(); Run(ctx) error}`。
  - 管理端口提供 `/healthz` `/readyz` `/metrics` `/buildinfo` `/loglevel`；开启 pprof 后另有 `/debug/pprof`。
- **命令行 `pkg/app/cli`**：`cli.Execute(cli.Spec{Name, EnvPrefix, Serve, Migrate})`，统一 `serve` / `migrate` / `version` 三个子命令。
- **配置 `pkg/conf`**：加载顺序为结构体默认值 → YAML → `IOT_<SVC>_` 环境变量（`__` 表示嵌套）→ `*_FILE` secret 文件；加载后调用 `Validate()`。
- **错误 `pkg/errorx`**：
  - Code（与 gRPC 一一对应，但不依赖 gRPC）+ Reason + Message + Metadata，不可变；`errors.Is` 按 Reason 判断。
  - `Catalog` 提供多语言消息；`FromReason(生成的错误枚举, msg)`。
- **日志 `pkg/log`**：slog JSON，trace_id 与请求级字段固定在顶层；提供 `log.Err(err)` 和 `Secret` / `Mask` 脱敏。
- **gRPC `pkg/grpcx`**：
  - 服务端：`grpcx.NewServer(cfg, ServerDeps{Logger, Registry, Health, Verifier, Authorizer, Catalog, Domain})`。拦截器链依次为 recovery、metrics、日志、错误映射、方法注解鉴权、protovalidate。
  - **安全默认**：未声明 `(iot.common.v1.auth)` 的方法一律拒绝；`allow_anonymous=true` 的方法可匿名访问；`internal=true` 的方法只允许内部服务调用。
  - 客户端：`grpcx.Dial(cfg, tokenSource)`，提供 round_robin、UNAVAILABLE 重试、令牌透传，并把 status 还原为 errorx。
  - 两个接口 `TokenVerifier` / `Authorizer` 尚无实现，属于 3.5.1 E。
- **HTTP `pkg/httpx`**：
  - 中间件：RequestID / Recover / AccessLog(level) / Metrics / Tracing / BodyLimit / SecurityHeaders / CORS。
  - 统一错误体 `ErrorWriter`。
  - `GatewayOptions` 配置请求头**白名单**，防止通过 `Grpc-Metadata-*` 伪造主体令牌。
- **代码生成与契约检查**：
  - `make proto` 生成代码，`make check-generated` 检查生成代码漂移。
  - 错误枚举标注 `(iot.common.v1.error_default_code)`，由插件生成 `Reason()` / `Code()`。
  - buf：STANDARD + COMMENTS 规则，排除与 AIP 冲突的两条；Delete 允许返回 Empty。
  - api-linter：已关闭 Java 规则、`name-suffix`、`0133 request-id-field`，并单独豁免 `iot/testing/**`。
- **模块门禁**：
  - archcheck 校验依赖矩阵（见 AGENTS.md §3.1）、replace 指向、go / toolchain 版本一致性。
  - covercheck 门禁：pkg / protocol ≥ 80%，biz ≥ 70%。

### 3.4 被终止的在途任务及编号处理

终止时有 4 个子代理在各自的 git worktree 中开发（之前按 0004–0007 分配编号）；另有 2 个任务已计划、尚未启动（原定 0008、0009）。

| 原编号（作废） | 任务 | 终止时状态 | 处理 |
|---|---|---|---|
| 0004 | 本地全栈 compose 环境 | 只读过文档，零产出 | worktree 已自动清理 |
| 0005 | 数据访问基础库（db / cache / pagination） | 只读过文档，零产出 | 同上 |
| 0006 | TDengine 访问库 + 技术验证④ | 只往 pkg/go.mod 加了 driver-go v3.8.2 | worktree 与分支已删除 |
| 0007 | 消息基础库（mq / leader） | 只读过文档，零产出 | worktree 已自动清理 |
| （0008） | 安全基础库 | 未启动 | — |
| （0009） | CI 流水线 | 未启动 | — |

- **编号规则**：0004 已被本交接文档占用，上述编号全部作废。每个任务开工前执行 `make next-change-id` 取号，下一个可用编号是 **0005**。
- **ADR 编号**：ADR 独立编号，下一个是 **0019**，原计划用于 TDengine 验证报告。

### 3.5 未完成工作清单

#### 3.5.1 P0 剩余任务（详细规格）

**推荐执行顺序与依赖**

```mermaid
flowchart LR
  A["A 本地全栈 compose"] --> S1["① mochi PUBACK 技术验证"]
  A --> S3["③ GB28181 + ZLMediaKit 技术验证"]
  A --> G["G 统一 Dockerfile / iotctl / 示例服务 / make e2e·seed"]
  B["B 数据访问库"] --> D["D 消息库（outbox 复用 PG）"]
  C["C TDengine 库 + ④ 验证"] --> V["P0 验收"]
  D --> S1
  E["E 安全库"] --> G
  F["F CI 流水线"] --> V
  S1 --> V
  S2["② LwM2M 技术验证"] --> V
  S3 --> V
  G --> V
  V --> P1["P1 身份与模型"]
```

B、C、E、F 互不依赖，可以并行。并行开发时注意 `pkg/go.mod` / `go.sum` 合并冲突，处理办法见 3.7。

**A 本地全栈 compose 环境**

- **范围**：
  - `deploy/compose/**`，以及 `deploy/{postgres,valkey,nats,tdengine,seaweedfs,zlm,observability}/**`；
  - `docs/ops/local-environment.md`；
  - Makefile 中的「本地环境」部分。
- **docker-compose.yaml**：
  - `name: iot-platform`；profiles 分为 `infra` / `observability` / `tools`。
  - 每个服务都要有 healthcheck 和命名卷；端口可以用环境变量覆盖。
- **镜像版本（已核实，必须固定）**：

  | 类别 | 镜像 |
  |---|---|
  | 数据存储 | postgres:17.11、valkey/valkey:8.1.11、tdengine/tsdb:3.4.3.9、chrislusf/seaweedfs:4.52 |
  | 消息 | nats:2.15.2 |
  | 媒体（按 digest 固定） | `zlmediakit/zlmediakit@sha256:96182a1d07cea1ed9ec6d8bdd9df5a0524b7dc3281f17ec7bf71967117806e94` |
  | 可观测性 | otel/opentelemetry-collector-contrib:0.165.0、prom/prometheus:v3.16.0、prom/alertmanager:v0.34.2、grafana/grafana:13.2.5、grafana/loki:3.6.20、grafana/tempo:2.10.10 |
  | 其他 | exporter（postgres / redis / nats）、mailpit、telemetrygen 需自行查询稳定标签后固定 |

- **PostgreSQL**：
  - 创建 14 个库：iot_iam、iot_product、iot_device、iot_pki、iot_command、iot_scheduler、iot_rule、iot_alarm、iot_notify、iot_ota、iot_data、iot_asset、iot_edge、iot_video。
  - 角色按 `database-postgresql.md` 划分（migrator / app 等，app 账号不能是 owner，否则 RLS 不生效）。
- **Valkey**：requirepass + ACL，按设计 §5.5 的 key 归属建用户：

  | 服务 | key 前缀 |
  |---|---|
  | connector | `iot:sess:*`、`iot:node:*` |
  | data-writer | `iot:dp:*` |
  | command | `iot:cq:*` |
  | rule | `iot:rs:*` |
  | scheduler | `iot:sch:*` |

- **NATS**：
  - 开启 JetStream（文件存储）和监控端口 8222。
  - 账号设置 SYS + IOT，每个服务一个用户。
  - 生产环境的 subject 授权方案写入文档。
- **TDengine**：单节点 + taosAdapter（6041），healthcheck 用 REST。
- **SeaweedFS**：`weed server -s3` 方式启动，由初始化容器创建 7 个 bucket：iot-firmware、iot-files、iot-exports、iot-video、iot-edge、iot-archive、iot-observability。
- **ZLMediaKit**：配置 secret，开放少量 RTP 端口段。
- **可观测性组件**：

  | 组件 | 配置要点 |
  |---|---|
  | OTel Collector | otlp 接收 + filelog（采集 docker 容器日志、解析 slog JSON）；tail_sampling（错误与慢请求全保留）；输出到 Tempo、Loki |
  | Prometheus | 开启 exemplar 存储与 remote-write receiver；file_sd 目录；基础告警规则 |
  | Alertmanager | 告警发到 mailpit |
  | Loki | OTLP 写入 + structured metadata |
  | Tempo | metrics_generator remote_write 到 Prometheus |
  | Grafana | provisioning 数据源，打通三方关联：exemplar → Tempo、Loki 的 trace_id → Tempo、Tempo 跳转 Loki / Prometheus（含 serviceMap）；附基础设施看板 |

- **配套文件与目标**：
  - `.env.example`：全部开发口令。`make up` 时自动复制为 `.env`，`.env` 必须忽略。
  - Makefile 目标：`up` / `up-infra` / `up-obs` / `down` / `ps` / `logs` / `clean-data`（需 `CONFIRM=1`）/ `smoke`。
- **`smoke.sh` 验证项**：
  - 各库可用 migrator / app 两个账号连接；
  - Valkey 能用 ACL 用户访问；
  - NATS JetStream 正常；
  - TDengine REST 可用；
  - S3 bucket 齐全；
  - Grafana 数据源 health 正常；
  - 用 telemetrygen 发送 trace 和 log，能分别在 Tempo、Loki 中查到。
- **验收**：
  - 全部服务 healthy，`make smoke` 全部通过；
  - `docs/ops/local-environment.md` 包含 Mermaid 拓扑图、端口表、账号表和排障说明。

**B 数据访问基础库（pkg/db、pkg/cache、pkg/pagination）**

- **pkg/db（pgx v5）**：
  - `Config` 字段：DSN、连接池参数、statement / lock / idle-in-tx 三类超时、ApplicationName、QueryExecMode（PgBouncer 场景用 simple_protocol）。
  - `Open` 能力：
    - 通过 RuntimeParams 设置超时；
    - OTel 追踪（自写 `pgx.QueryTracer`，或使用仍在维护的库）；
    - 连接池指标 `iot_db_pool_*`；
    - 提供 `Checker()`，实现 sqlc 所需的 DBTX 接口。
  - 事务：
    - `InTx`：遇到 40001 / 40P01 时退避重试；
    - `WithTenant`：执行 `set_config('app.tenant_id', $1, true)`；
    - `AsPlatform`：设置 `app.bypass_rls`，用于平台级跨租户操作。
  - RLS 策略 SQL 生成函数：ENABLE + FORCE。
  - `MapError` 映射到 errorx：

    | PG 错误 | errorx |
    |---|---|
    | ErrNoRows | NotFound |
    | 23505 | AlreadyExists |
    | 23514 / 22xxx | InvalidArgument |
    | 40001 / 40P01 | Aborted |
    | 57014 | DeadlineExceeded |
    | 连接类错误 | Unavailable |

  - `Migrator`：基于 goose v3 Provider，嵌入 FS，用 `lock.NewPostgresSessionLocker`。支持 up / up-to / down / down-to / redo / reset / status / version，可直接接入 `cli.Spec.Migrate`。
  - `partman`：按月分区 `<table>_pYYYYMM`，预建未来分区，过期分区先 DETACH 再 DROP；带可选的维护组件（带 leader 钩子）。
- **pkg/cache**：
  - Valkey UniversalClient，含 Sentinel / TLS 配置、redisotel 追踪、连接池指标 `iot_cache_pool_*`、Checker。
  - 泛型本地缓存 `Local[K, V]`：基于 otter v2，使用前先确认其维护状态；提供 TTL、`GetOrLoad` + singleflight、NotFound 负缓存、命中率指标。
- **pkg/pagination**：
  - 按 `api-design.md` 规范化 page_size / skip / offset。
  - page token 编码为 base64url，并做 HMAC-SHA256 签名，内容包含 offset 或 keyset、过滤条件哈希、版本号。
  - 校验失败返回 `INVALID_PAGE_TOKEN`。
- **测试**：
  - 单测覆盖率 ≥ 80%。
  - 集成测试（testcontainers，postgres:17.11、valkey/valkey:8.1.11）必须覆盖：
    - 序列化冲突时的重试；
    - RLS 真实隔离（用非 owner 角色验证）与 bypass；
    - 迁移；
    - 分区；
    - 唯一约束冲突的映射。

**C TDengine 访问库（pkg/tdx）+ 技术验证④（ADR-0019）**

- **已核实的事实**：
  - driver-go 最新版本为 **v3.8.2**；纯 Go 实现为 `taosWS`（database/sql）和 `ws/unified`（STMT2、多端点故障切换）。
  - **必须能以 `CGO_ENABLED=0` 编译**，禁止引用 taosSql / wrapper。
  - 复合主键规则（3.3.0.0 起）：第二列可以声明为 PRIMARY KEY；`(ts, key)` 完全相同时覆盖写入。
  - 容量限制：单行 48KB；每表最多 4096 列（含标签）；最多 128 个标签；单条 SQL 最长 1MB。
- **pkg/tdx 交付物**：
  - `Config`（多个 taosAdapter 端点）、`Open` / `DB()` / `Checker()`。
  - Schema 操作：`EnsureDatabase`（KEEP / REPLICA / PRECISION / CACHEMODEL / VGROUPS 等）、`EnsureSuperTable`（含复合主键）、`AddColumns`（先 DESCRIBE 再比对差异）、`DropTables`。
  - 标识符校验：只允许 `[a-z][a-z0-9_]*`。
  - TSL 类型映射：int→INT、long→BIGINT、float→FLOAT、double→DOUBLE、bool→BOOL、enum→INT、date→BIGINT、text→VARCHAR(n)。
  - 行长预算：上限约 40KB。
  - 写入：`WriteBatch`，基于 STMT2，通过 `USING … TAGS` 自动建子表，子表名为 `{前缀}_{deviceId 32 位 hex}`。schema 不一致时返回 `ErrSchemaMismatch`，瞬时错误自动重试，写入指标为 `iot_tdx_*`。
  - 查询构造器：强制带时间范围与 LIMIT，支持 INTERVAL、`PARTITION BY tbname`、游标分页。
- **验证项（结果写入 `docs/adr/0019-tdengine-stmt2-verification.md`）**：
  1. STMT2 吞吐（不同批量、不同并发下的 rows/s）；
  2. 自动建子表；
  3. 负载下执行 ADD COLUMN 的影响及应对；
  4. 复合主键语义；
  5. **无复合主键的属性表在同一 ts 只写部分列时，其他列是置 NULL 还是保留**（这决定 data-writer 的合并策略，必须给出明确结论）；
  6. CACHEMODEL 下 LAST 查询的延迟；
  7. KEEP；
  8. 多端点故障切换（单节点无法验证的项，给出集群验证方案）。
- 验证结论若影响设计文档 §5.5，同步修订设计文档与 `database-tdengine.md`。

**D 消息基础库（pkg/mq、pkg/leader）**

- **连接**：`Config`（Servers / 账号 / NKey / Creds / TLS / 重连参数）；`Connect` 返回 `*Conn`（含 `jetstream.JetStream`、重连指标 `iot_mq_*`、`Checker`，关闭时 drain）。
- **stream / subject / 分区**：
  - `EnsureStreams` 必须幂等。
  - 按设计 §5.4 提供标准 stream 构造函数：UPLINK_{p}、EVENTS_{p}、TRACE_{p}、DOMAIN、TASKS、NOTIFY、AUDIT、SINK、SUB、DLQ。
  - 提供 subject 构造函数；分区函数用 fnv-1a。
- **发布**：
  - 消息头必须包含：`Nats-Msg-Id`=mid、CloudEvents 字段（ce-specversion / id / type / source / time / tenant）、content-type，以及经 `otelx.Propagator` 注入的 traceparent。
  - 支持 JetStream 同步发布、异步批量发布、core 发布、Request/Reply。
- **消费者**（`Consumer`，实现 app.Component）：
  - 可同时消费多个分区 stream；参数包括 Durable / 过滤 / AckWait / MaxDeliver / BackOff / MaxAckPending / 批量 / 并发 / DLQ。
  - 结果语义：

    | 处理结果 | 动作 |
    |---|---|
    | nil | Ack |
    | `mq.Retry` | NakWithDelay |
    | `mq.Permanent` | 写入 DLQ 后 Term |
    | 其他错误 | 退避后 Nak |
    | 达到 MaxDeliver | 写入 DLQ 后 Term |

  - 从消息头提取追踪上下文；提供指标；优雅 drain。
- **outbox**：
  - PG 表 DDL 以嵌入 SQL 的形式提供，供各服务的迁移引用。
  - `Writer.Add(ctx, pgx.Tx, Event)` 在业务事务内写入。
  - `Relay` 经 leader 选主后执行 `FOR UPDATE SKIP LOCKED` → 发布（以事件 id 作为 Nats-Msg-Id）→ 标记已发布，并定期清理。
  - 直接使用 pgx。
- **inbox**：`Store.Seen(ctx, key, ttl)`，提供 Valkey（SET NX EX）与内存两种实现。
- **pkg/leader（NATS KV）**：
  - 用 Create 竞选，每 TTL/3 用 Update(last revision) 续约；续约失败即失去 leadership，并取消 onElected 的 ctx。
  - 用 watch 等待下一次竞选机会；`FencingToken(ctx)` 返回 revision；退出时按 revision 让出。
- **测试**：集成测试使用 testcontainers（nats:2.15.2 `-js`、postgres:17.11），覆盖：
  - 消息去重；
  - 追踪上下文传播；
  - 各种错误语义与 DLQ；
  - outbox 的事务一致性与重发去重；
  - 选主互斥、接任、fencing 单调递增、断网失去 leader。

**E 安全基础库（pkg/crypto、pkg/authn、pkg/authz、pkg/egress、pkg/ratelimit）**

- **pkg/crypto**：
  - **KEK**：
    - `Keyring`：AES-256-GCM，多版本；
    - `KMS` 接口，提供本地实现与 OpenBao / Vault Transit 实现。
  - **信封加密**：
    - 每个租户一个 DEK，wrapped 形式由各服务存入自己库中的 `DEKStore`（接口；测试用内存实现）；
    - 密文格式带版本号，支持 KEK 轮换与 Rewrap。
  - **其他**：argon2id（PHC 格式，含 Verify、NeedsRehash）、HMAC、安全随机数、常量时间比较。
- **pkg/authn**：
  - **用户令牌**：
    - Ed25519 的 JWT 签发与校验（带 kid，支持轮换）、JWKS 生成与远程拉取缓存；
    - UserClaims 包含 sub / tid / sid / roles / ds / orgs / pv / amr / padm。
  - **内部主体令牌**（约 60 秒有效）：
    - 实现 `grpcx.TokenVerifier`，即 `VerifyPrincipalToken`；
    - 实现 `grpcx.TokenSource`：服务身份令牌，缓存至快过期时再刷新。
  - **AK/SK 签名**：
    - 规范请求由 method、path、排序后的 query、签名头（host / content-type / x-iot-timestamp / x-iot-nonce）、body sha256 组成；
    - 请求头：`X-Iot-AccessKey` / `X-Iot-Timestamp` / `X-Iot-Nonce` / `X-Iot-Signature`（HMAC-SHA256），以及版本头；
    - 校验：时间窗 5 分钟，nonce 防重放（`NonceStore` 提供 Valkey 与内存实现）。
  - **不在本库范围**：设备侧签名（MQTT 口令、HTTP/CoAP 令牌）。这部分放到 `protocol` 模块，P1/P2 由 SDK 与 connector 共用。
- **pkg/authz**：
  - **权限码**：解析与匹配，支持通配，如 `device:*:read`、`*`。
  - **授权器**：
    - `RoleProvider` 接口：按租户与角色返回权限，附带版本号；
    - `Authorizer` 实现 `grpcx.Authorizer`：带缓存（key 为租户 + 角色 + perm_ver），平台管理员可旁路，应用主体按 Scopes 求交集。
  - **数据范围**：提供 `ScopeFilter`；`CheckTenant` 用于 BOLA 防护，跨租户访问返回 `TENANT_MISMATCH`。
- **pkg/egress**：
  - **目标策略**：默认禁止私网、回环、链路本地、CGNAT、元数据地址、IPv6 ULA 等；支持 Allow / Deny 名单。
  - **连接与请求**：
    - 在 `Dialer.Control` 中按实际连接的 IP 校验，防 DNS rebinding；
    - HTTP 客户端：重定向逐跳校验并限制次数，设置超时，限制响应体大小，支持代理；
    - 通用 `DialContext`，供 Kafka / MQTT / AMQP / DB 等 TCP 类 sink 使用。
  - **配置期校验与签名**：`ValidateURL`；webhook HMAC 签名头 `X-Iot-Signature: t=…,v1=…`。
- **pkg/ratelimit**：
  - 分布式限流：Valkey GCRA（go-redis/redis_rate v10）；
  - 本地限流：按 key 的 x/time/rate，用 LRU 淘汰；
  - 统一结果 `Result{Allowed, Remaining, RetryAfter}`。
- **测试**：
  - 单元测试为主；
  - nonce 与限流做 Valkey 集成测试；
  - Transit KMS 可用 OpenBao 开发容器做集成测试（可选）。

**F CI 流水线与仓库协作模板**

- **`.github/workflows/ci.yml`**：
  - 基础设置：触发条件为 push(main) 与 pull_request；权限最小化（`contents: read`）；配置 concurrency；setup-go 缓存 `**/go.sum`。
  - jobs：

    | job | 内容 |
    |---|---|
    | lint | `make tools lint check-generated`，PR 上加 `lint-breaking` |
    | docs | `make docs-lint`；PR 上执行 `scripts/check-change-record.sh --range origin/<base>...HEAD`，并逐个 commitlint |
    | test | `make test cover-check`，上传覆盖率产物 |
    | integration | `make test-integration` |
    | security | `make vuln secrets license-check` + trivy fs |
    | build | `make build` |

  - **变更行覆盖率 ≥ 80%** 门禁目前未实现，需要在本任务中补上（自研或选用工具）。
- **其他工作流与配置**：
  - `release.yml` 骨架：tag 触发、SBOM（syft）、cosign 无密钥签名；镜像部分待 G 完成后补齐。
  - `dependabot.yml`：覆盖全部模块目录、github-actions、docker。
  - 第三方 action 一律**按 commit SHA 固定**，并注释对应版本。
- **协作模板**：
  - PR 模板：改动记录链接、变更说明、测试证据、风险与回滚、关联 ADR、DoD 勾选项；
  - Issue 模板：bug、feature、config；
  - `CODEOWNERS`：`* @dengxinlin`。
- **actionlint**：加入 tools 模块与 Makefile，作为新目标 `lint-ci` 并纳入 `lint`。

**G 构建与运行配套**

- **统一镜像构建**：`deploy/docker/Dockerfile`，多阶段构建，`CGO_ENABLED=0`，基础镜像为 distroless nonroot，根文件系统只读；通过 `--build-arg SVC=` 指定服务；构建时只拷贝该服务依赖的模块，在 `GOWORK=off` 下编译。
- **`scripts/docker-build.sh`**：`make docker` 已引用这个脚本，但脚本目前**不存在**。
- **`apps/iotctl` 骨架**：模块、cobra 命令、加入 `go.work` 与 archcheck 依赖矩阵。功能包括：
  - 密钥：KEK、JWT 密钥、平台 CA 的初始化与轮换；
  - TDengine：库初始化；
  - 其他：种子数据、健康检查。
- **Makefile 新目标**：`make seed`、`make e2e`（P0 先定义框架，P1 起逐步补充用例）。
- **P0 验收需要的示例服务**：用 app 骨架运行，接入 compose 可观测栈，验证指标的 exemplar → Tempo → Loki 能互相跳转。可以由技术验证①的原型兼任。

**技术验证①②③（每项一份 ADR，编号从 0020 起；ADR-0019 留给 C）**

- **① mochi-mqtt**：
  - 在 `OnPublish` hook 中同步等待 JetStream ack，之后才回 PUBACK，并量化对吞吐的影响。
  - 跨节点踢线：两个 broker 实例共用 Valkey 会话注册表，通过 NATS 节点 subject 传递踢线指令，epoch 用 INCR 生成、Lua CAS 写入。
  - QoS1 下行用 `OnQosComplete` 回执。
  - **注意**：mochi 会拒绝客户端向大小写不敏感的 `$SYS` 前缀 Topic 发布消息，因此平台 Topic 采用 `/sys/...`。
  - 上游自 2025-03 起停滞，必要时 fork 到 `third_party/` 并通过 replace 引入。
- **② LwM2M**：
  - 基于 plgd-dev/go-coap v3 自研注册与读取流程，与 Eclipse Leshan 客户端互通。本机没有 Java，Leshan 用 eclipse-temurin 容器运行，jar 包从 Maven Central 获取。
  - 公开可用的 Go LwM2M 库（cB-Sigma 等）都不成熟，只作参考。
- **③ GB28181**：
  - 用 sipgo（v1.7）实现 SIP 注册、目录查询和 INVITE。
  - 用第二个 ZLMediaKit 实例模拟摄像头：通过 `startSendRtp` 推送 PS 流；主 ZLM 用 `openRtpServer` 收流，验证可以播放。
  - GB2312 编码的 MANSCDP 报文用 `x/text` 处理；可参考 `thinkgos/sip-gb28181`。

**P0 总体验收**（设计文档 §10）

- `make ci` 全绿；compose 中的依赖全部 healthy。
- 示例服务的指标、追踪、日志可以在 Grafana 中互相关联跳转。
- 四份技术验证报告写入 ADR。

#### 3.5.2 P0 已知技术债与缺口

| # | 事项 | 来源 / 建议 |
|---|---|---|
| 1 | 用 forbidigo / gocritic ruleguard 自动拦截：biz 层 panic、业务代码中的 `time.Now`、在 script-runner 之外使用 goja、未经 egress 的出站请求 | 0001 遗留。ruleguard 可按包路径限定规则范围 |
| 2 | covercheck 按服务分别统计 biz 覆盖率（目前所有服务合并计算） | 0001 遗留，首批服务落地时实现 |
| 3 | 错误码 reason 全局唯一性检查，以及错误码文档 `docs/api/error-codes.md` 的生成 | 0003 遗留 |
| 4 | 日志采样（高频路径） | 0002 遗留 |
| 5 | 生产环境存在默认密钥或口令时拒绝启动 | AGENTS.md §8 红线，随首批服务的配置 `Validate()` 实现 |
| 6 | `make e2e`、`make seed`、`make docker`（缺 `scripts/docker-build.sh`）尚不可用；`make up/down/ps/logs` 依赖任务 A | README 已标注 |
| 7 | git-cliff 未纳入 tools 模块（CHANGELOG 目前手工维护） | 0001 遗留 |
| 8 | lefthook 钩子默认没有安装，需执行 `make hooks`；提交钩子在 amend 与同一分支的后续提交上会误拦，可设置 `LEFTHOOK_EXCLUDE=change-record` 绕过（见 git-workflow.md） | 0001 遗留 |
| 9 | 项目许可证 LICENSE 未定 | 需要仓库所有者决定 |
| 10 | SECURITY.md 中的漏洞报告邮箱是占位符 | 需要仓库所有者提供 |
| 11 | `make vuln`、`make license-check` 已定义，但未纳入 `make ci`；计划在任务 F 中加入 CI | — |
| 12 | 设备接入协议规范 `docs/protocol/device-protocol-v1.md` 尚未编写（设计文档 §8 列为关键文件） | P0 / P2：在 connector 实现前完成 |
| 13 | apigw 的 OpenAPI 聚合与 Swagger UI；幂等键（`Idempotency-Key` / `request_id`）在网关还是服务端去重 | P1 apigw 设计时确定（api-design.md API-82） |
| 14 | 各服务设计文档 `docs/design/<svc>.md`、运维文档 `docs/ops/*`、安全文档 `docs/security/*` 均未编写 | 随各阶段补齐（DoD 要求） |

#### 3.5.3 需要仓库所有者确认的约定

以下约定已写入规范 / ADR，并按其执行，所有者可随时调整：

1. **分页**：管理列表用 AIP 的 `skip` + `total_size` 实现「页码 + 总数」。
2. **长任务**：返回任务资源或 Jobs，不使用 `google.longrunning.Operation`。
3. **错误枚举的使用位置**：biz 层只使用 errorx 哨兵错误；生成的错误枚举只出现在 service / data 层，并用一致性测试保证两者对齐。
4. **资源命名**：API 资源采用 AIP 风格的 `name`（如 `devices/{id}`），URL 仍是 `/api/v1/devices/{id}`；资源类型名为 `<domain>.iot/<Type>`。
5. **权限码**：动作 `read` 同时覆盖 Get 与 List。
6. **数据库账号划分**：`_migrator` / `_app` / `_platform` / `_ro`。
7. **命名约定**：事件类型（ce-type）与 JetStream 消费者的命名规则，见 `messaging-nats.md`。
8. **ADR 状态**：已接受的 ADR 可以由新 ADR 标记为「已废弃 / 已取代」。
9. **许可证与安全邮箱**：见 3.5.2 第 9、10 项。

#### 3.5.4 P1–P10（全部未开始）

| 阶段 | 范围 | 验收要点 |
|---|---|---|
| P1 身份与模型 | iam 核心（租户、用户 / 部门、角色权限菜单、数据权限、登录 / 刷新 / 锁定 / 验证码、AK/SK、审计消费）、apigw、product、device 核心（注册 / 凭证 / 标签 / 分组 / 检索 DSL / 导入导出）、pki 基础 | 登录 / RBAC / 数据权限 / BOLA / AK-SK / 限流；物模型发布、兼容性与行长预算；导入任务；证书签发与吊销 |
| P2 核心数据链路 | connector-mqtt、processor、data（writer + api）、command 基础、scheduler、script-runner、push、Go SDK + simulator | 本机 10 万连接 + 1 万 msg/s 持续 30 分钟零丢失；kill -9 后无幽灵在线；重投幂等；TDengine 宕机时链路不阻塞，恢复后补写完整；脚本资源耗尽被隔离 |
| P3 规则 / 告警 / 通知 | rule（eval + sink + egress + 托管订阅）、alarm、notify | sink 故障按租户隔离；告警风暴演练；SSRF 与 DNS rebinding 被拦截；通知实际送达 |
| P4 设备运维能力 | 网关子设备、影子、远程配置、NTP、文件、证书轮换 / JITP / CA 注册、动态注册、Jobs、OTA、IAM 全量、配额、租户注销 saga | 越权矩阵、ZAP、OTA 熔断演练、注销级联清理 |
| P5 生产化 | Helm 全量、高可用、备份恢复、升级回滚、看板 / 告警 / SLO / runbook、混沌测试、百万级压测方案与本机基线、安全评审 | 演练报告，故障注入零丢失，无高危漏洞 |
| P6 多协议扩展 | connector-http、connector-coap + LwM2M 全功能、connector-tcp、云云对接 | Leshan / Anjay 互通，各协议上下行，休眠态 |
| P7 资产与空间 | asset、告警资产传播、资产维度数据权限 | 子树统计、围栏触发场景、计算指标写入 TDengine |
| P8 边缘 | edge、edge-agent、安全隧道 | Modbus / OPC UA 上云、断网补传、离线规则、隧道 SSH、升级回滚 |
| P9 视频 | video（GB28181 全功能）+ ZLMediaKit + ONVIF + 云录像 + 级联 | 注册、目录、点播、回放、PTZ、报警入平台、级联 |
| P10 增值与发布 | 计费账单、License、国密 TLCP（可选）、JT/T 808 插件、allinone、文档终稿、v1.0.0 | 回归全绿，发布物齐全 |

各阶段的完整功能点见设计文档 §6；19 个服务的职责与存储归属见 §2。

### 3.6 环境与工具要点（含踩坑记录）

**本机与工具链**

- **主机与工具**：WSL2，16 核 / 30GB；Docker 29.8，Compose v5.5；Node 24（npx 用于 markdownlint）。本机没有 Java，Leshan 需要用容器运行。
- **Go 版本**：本机安装的是 1.26.6，所有模块声明 `go 1.27.0` + `toolchain go1.27.3`，由 GOTOOLCHAIN=auto 自动下载。不要把 go 指令改回 1.26，主流工具要求 ≥ 1.27。
- **开发工具**：执行 `make tools`，编译到 `.cache/tools/bin`（首次约 1 分钟），Makefile 已把该目录加入 PATH。
  - 不能用 `go tool -modfile=tools/go.mod`：根目录没有 go.mod，这条路走不通。
  - tools 模块不加入工作区；在其目录下执行命令时要加 `GOWORK=off`。
- **工具版本**：buf 1.74.0、golangci-lint 2.15.0、sqlc v1.31.1、gofumpt v0.12.0、mockgen v0.6.0、lefthook 2.2.2、commitlint v0.12.0、protoc-gen-go v1.36.12、protoc-gen-go-grpc 1.6.2、grpc-gateway / openapiv2 v2.33.0。
- **主要依赖版本**：

  | 依赖 | 版本 |
  |---|---|
  | OTel | 1.47 |
  | otelgrpc / otelhttp | 0.72 |
  | semconv | v1.43.0 |
  | grpc | 1.85 |
  | grpc-gateway | v2.33 |
  | protovalidate | 1.4.0 |
  | client_golang | 1.25 |
  | koanf | v2.4.1 |

  buf 依赖的 commit 已在 `api/buf.lock` 中锁定。
- **docs-lint 使用的 Mermaid 渲染器**：Docker 镜像 `minlag/mermaid-cli:12.0.1`（已拉取）。没有 Docker 时回退到 npx。

**踩坑记录**

1. **Bash 工作目录会持续生效**：执行过 `cd` 后，后续命令都在新目录下运行，一律使用绝对路径。zsh 中取管道退出码要用 `pipestatus`，没有 `PIPESTATUS`。
2. **仓库根目录下 `./...` 不会跨模块**：Makefile 已经逐个模块循环执行。添加依赖要在对应模块目录下执行 `GOWORK=off go get` 与 `GOWORK=off go mod tidy`；本地模块之间的依赖必须写 replace，archcheck 会做校验。
3. **commitlint 会优先读取管道 stdin**：命令中加 `--message <文件> </dev/null`。
4. **tools 模块共用一个 go.mod，工具依赖之间可能冲突**：gitleaks 曾因 `charmbracelet/x/cellbuf` 编译失败，升级到 v0.0.15 后解决。
5. **gRPC 的 retryPolicy 要求 maxAttempts ≥ 2**：小于 2 时不要生成重试策略，`grpcx.serviceConfig` 已处理。
6. **semconv v1.43.0 没有 `DeploymentEnvironmentName()` 函数**：改用 `DeploymentEnvironmentNameKey.String()`。
7. **gosec G115 会识别边界检查**：已经做了越界判断的地方不需要再加 nolint，否则 nolintlint 会报错。
8. **buf STANDARD 与 AIP 有冲突**：已在 `api/buf.yaml` 中排除冲突规则。api-linter 用 `--set-exit-status`，从描述集读取（参见 `make lint-proto`）。
9. **grpc-gateway 默认会转发 `Grpc-Metadata-*` 头**：已改为白名单，否则可伪造主体。新增需要转发的头时，修改 `httpx.forwardedHeaders`。
10. **grpcx 的 recovery 位于拦截器最外层**：它返回的错误不会经过错误映射，所以 `onPanic` 自己返回已映射的 status。
11. **MinIO 社区版已归档**：对象存储统一走 S3 协议，开发环境用 SeaweedFS，客户端用 aws-sdk-go-v2（checksum 设为 WhenRequired）。
12. **子代理使用 worktree 隔离时**，worktree 位于 `.claude/worktrees/`（已加入忽略），完成后由主流程集成。多个任务同时修改 `pkg/go.mod` / `go.sum` 时，集成方式见 3.7。

### 3.7 继续开发的流程

1. **开始一个任务**：
   1. `make next-change-id` 取号；
   2. 按模板新建 `docs/NNNN-<kebab>.md`，先写「计划」。
2. **开发**：
   - 遵守 AGENTS.md 与 `docs/standards/`；
   - 单元测试必须能用 `-race` 通过；需要真实依赖的写成集成测试（`//go:build integration` + testcontainers）；
   - 测试中禁止 sleep。
3. **验证**：`make ci`；有集成测试时执行 `make test-integration`；改了 proto 时执行 `make proto check-generated`。
4. **收尾**：
   1. 补全「实际改动」，把状态改为「已完成」；
   2. 在 CHANGELOG 的 `[Unreleased]` 中追加条目；
   3. 用 commitlint 校验提交信息（scope 必填，正文末尾加 `Co-Authored-By` 行）；
   4. 本地提交，**一个任务一个提交，不推送**。
5. **多个任务交叉修改同一文件时**（例如 Makefile、`pkg/go.mod`）：
   - 应先提交前一个任务再开始下一个；
   - 无法避免时，按 0001–0003 的做法精确暂存：用 `git hash-object -w` + `git update-index --cacheinfo` 暂存该任务对应版本的文件；
   - 提交后用 `git worktree add` 检出该提交，跑一遍门禁，确认独立可用。
6. **并行子代理**：
   - 用 worktree 隔离，每个子代理在自己的分支上提交；
   - 集成时 rebase 到 main：go.mod / go.sum 冲突按「取并集 → `GOWORK=off go mod tidy`」解决，然后 fast-forward 到 main，再跑一次 `make ci`。

### 3.8 关键文件索引

| 文件 | 作用 |
|---|---|
| `AGENTS.md` | 仓库约定（最高优先级） |
| `Makefile` | 统一入口（`make help`） |
| `go.work` / `go.work.sum` | 多模块工作区 |
| `tools/go.mod`、`tools/cmd/*` | 开发工具及自研 archcheck / covercheck / protoc-gen-go-errors |
| `.golangci.yml` | lint 规则：depguard 限制 biz 层依赖，forbidigo 禁止标准库 log / fmt.Print |
| `api/buf.yaml`、`api/buf.gen.yaml`、`api/api-linter.yaml` | proto 规则与生成配置 |
| `api/proto/iot/common/v1/annotations.proto` | `AuthRule`（权限码 / 匿名 / 审计 / 主体类型 / 仅内部）与错误码注解 |
| `api/proto/iot/event/v1/*.proto` | 上行信封、下行消息、投递回执、设备事件、领域事件 |
| `pkg/app`、`pkg/grpcx`、`pkg/httpx` | 服务骨架与 RPC / HTTP 基础 |
| `scripts/check-change-record.sh` | 改动记录 / ADR 命名检查与「必须新增记录」检查 |
| `docs/standards/*.md` | 开发规范（18 篇） |
| `docs/adr/*.md` | 架构决策（ADR-0001～0018） |
