# 0019 P0 总验收：可观测性示例服务、关联链路自动验证与验收报告

| 项目 | 内容 |
|---|---|
| 编号 | 0019 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 + 技术验证（验收） |
| 状态 | 已完成 |
| 关联 | 设计文档 §10（P0 行）、§11；[0004 项目交接](0004-project-handoff.md) §3.5.1「G 构建与运行配套」「P0 总体验收」、§3.5.2；[可观测性规范](standards/observability.md) OBS-20、OBS-50；ADR-0011、ADR-0019～ADR-0022；0006（compose）、0018（Dockerfile / iotctl） |

## 一、计划

### 1.1 背景与目标

P0 的各项任务（pkg 基础库、compose 全栈、CI、iotctl、四项技术验证）已经分别提交，但设计文档 §10 的 P0 验收标准中还有一项没有落地：**示例服务的指标、追踪、日志能在 Grafana 中互相关联跳转**（OBS-50）。0004 §3.5.1 G 把「P0 验收需要的示例服务」留给了本任务。此外需要一次完整的总验收：在干净的 worktree 中拉起全栈，执行全部门禁与验证，逐条对照验收标准给出结论和证据，并列出需要仓库所有者决定的事项与进入 P1 的前置条件。

目标：

1. 在 `test` 模块实现可运行的示例服务 `obsdemo`：`pkg/app` + `pkg/grpcx` + `pkg/httpx`，实现 `iot.testing.v1.EchoService`，经 grpc-gateway 暴露 REST，接入 `pkg/otelx` / `pkg/metrics` / `pkg/log`，延迟与计数指标带 exemplar。
2. 统一 Dockerfile 与 `make docker` 能构建它；compose 的 `demo` profile 运行它并接入可观测栈。
3. `scripts/verify-observability.sh` 与 `make verify-obs`：自动验证 exemplar → Tempo → Loki 的关联链路与 Grafana 数据源关联配置。
4. 全量验收（`make up`、`smoke`、`verify-obs`、`e2e`、`ci`、`test-integration`、`build`、`docker`）并写出验收报告。

### 1.2 范围

- 做：
  - `test/cmd/obsdemo`（main）与 `test/obsdemo`（装配、Echo 实现、演示认证、配置），含单元测试。
  - `deploy/docker/Dockerfile` 支持模块内任意 main 包（`MAIN` 构建参数）；`scripts/docker-build.sh` 支持 `test/cmd/<名称>` 目标。
  - compose `demo` profile：`obsdemo` 服务（只读根文件系统、丢弃 capabilities、healthcheck、secret 注入）；Prometheus 以 DNS 服务发现抓取 demo 目标（未运行时不产生 down 目标，不影响 `make smoke`）。
  - Makefile：`make up` 纳入 demo profile（启动前构建示例服务镜像）、`up-demo`、`verify-obs`；`COMPOSE_ALL` 加入 demo；e2e 透传示例服务地址。
  - `test/e2e` 新增示例服务 REST 用例（匿名回显、带令牌回显、未认证、参数校验、错误映射、伪造主体头）。
  - 验证中发现的小缺陷就地修复（例如 `pkg/httpx` 的 HTTP span 命名与 HTTP 指标 exemplar）。
  - 文档：`docs/ops/local-environment.md`（demo profile、verify-obs）、`docs/ops/container-images.md`、README 状态、CHANGELOG、本记录中的 P0 验收报告。
- 不做：
  - 不新增业务服务、proto 或数据库迁移；不改动四份技术验证 ADR 的结论。
  - LICENSE、安全邮箱等需要所有者决定的事项只列出，不擅自决定。
  - P1 的任何功能。

### 1.3 方案要点

**示例服务结构**

```mermaid
flowchart LR
  client["curl / e2e / verify-obs"] -->|"REST :8080<br/>traceparent 可选"| http
  subgraph obsdemo["obsdemo 进程（pkg/app）"]
    http["httpx 中间件链<br/>RequestID → Tracing → Metrics → AccessLog → Recover<br/>演示认证：Bearer → 主体令牌"]
    gw["grpc-gateway<br/>httpx.GatewayOptions"]
    cli["grpcx.Dial（回环）<br/>透传主体令牌"]
    srv["grpcx.Server<br/>拦截器链 + 鉴权注解"]
    echo["EchoService 实现<br/>子 span + 业务指标（exemplar）+ 日志"]
    admin["管理端口 :9090<br/>/metrics（OpenMetrics）"]
    http --> gw --> cli -->|"gRPC :9000"| srv --> echo
  end
  echo -.->|"OTLP"| otel["OTel Collector"] --> tempo[("Tempo")]
  obsdemo -.->|"stdout slog JSON → filelog"| otel --> loki[("Loki")]
  prom["Prometheus"] -->|"DNS SD 抓取"| admin
  graf["Grafana"] --> prom & tempo & loki
```

- REST 请求经 gateway 通过真实的 gRPC 连接（而不是 `RegisterXxxHandlerServer` 直调）进入服务端，完整经过 grpcx 拦截器链；一次请求产生 HTTP server span → gRPC client span → gRPC server span → 业务子 span 的完整追踪。
- 演示认证：`Authorization: Bearer <demo token>`（口令经 compose secret 以 `_FILE` 注入）在 HTTP 层校验通过后，用进程内临时 Ed25519 密钥经 `pkg/authn` 签发内部主体令牌，`grpcx.Dial` 的透传拦截器带给服务端，服务端以 `authn.PrincipalTokenVerifier` + `authz.Authorizer` 完成 `testing:echo:read` 鉴权。模拟 apigw 的职责，验证 authn / authz / grpcx 的组合可用。
- 指标：`grpc_server_handling_seconds`（grpcx 自带 exemplar）、`iot_http_request_duration_seconds`（httpx）、业务指标 `iot_obsdemo_echo_*`（`metrics.ObserveCtx` / `metrics.AddCtx`）。
- 日志：HTTP 访问日志与业务日志带 `trace_id` / `span_id`，容器 stdout 由 Collector filelog 采集进 Loki。

**verify-obs 验证流程**

```mermaid
sequenceDiagram
  participant V as verify-observability.sh
  participant D as obsdemo
  participant G as Grafana（数据源代理）
  participant P as Prometheus
  participant T as Tempo
  participant L as Loki
  V->>D: N 个 REST 请求（各自携带新的 traceparent）
  V->>G: 数据源 health 与关联配置（exemplar→Tempo、derived field→Tempo、Tempo→Loki/Prometheus）
  loop 直到超时
    V->>G: Prometheus query_exemplars（gRPC / HTTP / 业务指标）
  end
  G->>P: 代理查询
  V->>V: exemplar 的 trace_id ∩ 本次发出的 trace_id
  V->>G: Tempo /api/traces/{trace_id}
  G->>T: 代理查询，校验含 obsdemo 的 HTTP 与 gRPC span
  V->>G: Loki 按 tracesToLogsV2 的查询模板查询 trace_id
  G->>L: 代理查询，校验 structured metadata trace_id
  V->>P: span-metrics（Tempo→Prometheus）
```

全部查询经 Grafana 的数据源代理执行，验证的正是 Grafana 中「点击跳转」所走的路径。

**镜像构建**：Dockerfile 新增 `MAIN` 参数（默认 `./cmd/<模块目录名>`），`docker-build.sh` 把 `obsdemo` 解析为模块 `test`、入口 `./cmd/obsdemo`，构建上下文仍只含 `test` 及其 replace 的 `api`、`pkg`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无业务服务；新增测试模块中的示例服务 obsdemo |
| API / proto | 无变更（复用 `iot.testing.v1.EchoService`） |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | compose 新增 demo profile 与 `IOT_DEMO_*` 变量；Prometheus 新增 DNS SD 抓取任务；Dockerfile 新增 `MAIN` 参数；Makefile `up` 纳入 demo |

### 1.5 风险与回滚

- `make up` 纳入 demo 后首次启动需要构建镜像（约 1～2 分钟，有 BuildKit 缓存后为秒级）；回滚只需从 `up` 去掉 demo profile。
- Prometheus 的 demo 抓取任务在示例服务未运行时 DNS 解析失败，只产生日志、不产生 down 目标。
- `pkg/httpx` 的修复改变 HTTP span 名称（从 `GET unmatched` 变为 `GET <路由模板>`），属于修正，无兼容性问题。

### 1.6 验证方式

在本 worktree 中使用独立的 compose 项目名与端口：`make up`（含 demo）→ `make smoke` → `make verify-obs` → `make e2e`；`make ci`、`make test-integration`、`make build`、`make docker`；核对 ADR-0019～0022 的实测结论；最后 `compose down -v` 清理。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `test/obsdemo/config.go` | 示例服务配置（`app` / `grpc` / `http` / `demo`），`IOT_OBSDEMO_` 环境变量与 `_FILE`；`demo.api_token` 标注 `secret:"optional"`，生产环境拒绝弱口令 |
| 新增 | `test/obsdemo/server.go` | 装配：先监听端口，再创建 grpcx 服务端、回环 `grpcx.Dial`、grpc-gateway 与 HTTP 中间件链，交给 `pkg/app` 运行 |
| 新增 | `test/obsdemo/echo.go` | `EchoService` 实现：业务子 span、`iot_obsdemo_echo_requests_total` / `iot_obsdemo_echo_duration_seconds`（exemplar）、带 trace 的业务日志；`Fail` 按请求返回错误或 panic；`observe` 在延迟函数中记录指标、日志与 span 状态（panic 时不 recover、原样上抛给 grpcx，但仍记 `result="error"`、耗时与 span 错误状态） |
| 新增 | `test/obsdemo/auth.go` | 演示认证（模拟 apigw）：Bearer 令牌常量时间比较 → `authn` 签发内部主体令牌；服务端 `PrincipalTokenVerifier` + `authz.Authorizer` |
| 新增 | `test/obsdemo/probe.go` | `probe` 子命令：distroless 镜像的 healthcheck |
| 新增 | `test/obsdemo/obsdemo_test.go` | 单元测试：REST 全路径（14 个用例）、gRPC 鉴权规则、端口冲突、exemplar 与日志 trace_id、配置、probe、回环地址、panic 路径的业务指标 / span 状态 / 日志 |
| 新增 | `test/cmd/obsdemo/main.go` | 入口（`cli.Execute`：serve / version / probe） |
| 新增 | `test/e2e/obsdemo_test.go` | e2e：经 compose 中的 obsdemo 验证转码、认证、鉴权、校验、错误映射与请求头白名单 |
| 新增 | `scripts/verify-observability.sh` | 关联链路自动验证（`make verify-obs`），15 项检查；各检查函数在 `check` 的 `if` 中运行（errexit 不生效），取值失败处显式 `return 1` |
| 新增 | `deploy/observability/grafana/dashboards/iot-obsdemo.json` | 示例服务看板：HTTP / gRPC / 业务 RED（延迟面板开启 exemplar）、最近的追踪（TraceQL）、日志 |
| 新增 | `pkg/httpx/tracing_test.go` | span 命名、`http.route` 属性与 HTTP 指标 exemplar 的测试 |
| 修改 | `pkg/httpx/middleware.go` | `Tracing` 在内层返回后按路由模板更新 span 名并设置 `http.route`，与 `Metrics` 共用路由容器；新增可选 otelhttp 选项参数；文档注释写明推荐顺序，并说明路由模板目前只由 grpc-gateway 经 `SetRoute` 回填（标准库 `ServeMux` 需处理器自行调用） |
| 修改 | `pkg/httpx/gateway.go` | 路由模板回填改用 `runtime.HTTPPattern` 还原（修复 route 恒为 `unmatched`） |
| 修改 | `deploy/docker/Dockerfile` | 新增 `MAIN` 构建参数；去掉多余的 `go mod download` |
| 修改 | `scripts/docker-build.sh` | 支持 `test/cmd/<名称>` 与入口目录形式的目标；无参数时同时构建 `test/cmd/*`；新增 `INCLUDE_DEMO`（`PUSH=1` 时默认 0），推送时默认不含示例服务 |
| 修改 | `deploy/compose/docker-compose.yaml` | `demo` profile 的 `obsdemo` 服务与 file 来源的 secret |
| 修改 | `deploy/compose/.env.example` | `IOT_DEMO_HTTP_PORT` / `IOT_DEMO_GRPC_PORT` / `IOT_DEMO_ADMIN_PORT` / `IOT_DEMO_API_TOKEN` |
| 修改 | `deploy/observability/prometheus/prometheus.yaml` | `iot-demo` 抓取任务（DNS 服务发现） |
| 修改 | `Makefile` | `COMPOSE_ALL` 加入 demo；`env` 生成 compose secret 文件；新增 `docker-demo`、`verify-obs`；`up` 先构建镜像并纳入 demo；`e2e` 透传示例服务地址与令牌、就绪检查加入 obsdemo |
| 修改 | `test/go.mod`、`test/go.sum` | 示例服务直接使用的模块提升为直接依赖（均已在 `pkg` 的依赖图中，版本不变，无新增第三方模块） |
| 修改 | `test/e2e/doc.go` | 包注释 |
| 修改 | `docs/ops/local-environment.md` | 快速开始、目标表、前置条件（jq、git）、profile 与端口表、第 9 节改写为「demo profile 与关联验证」、端口段重叠的注意事项 |
| 修改 | `docs/ops/container-images.md` | 构建目标与 `MAIN` 参数、`.dockerignore` 与 test 模块的说明、`INCLUDE_DEMO` 参数 |
| 修改 | `docs/standards/observability.md` | §2.4 写明 HTTP 中间件顺序 |
| 修改 | `README.md`、`CHANGELOG.md` | 当前阶段与 P0 状态、命令表；`[Unreleased]` 的 Added / Fixed |
| 删除 | — | — |

### 2.2 与计划的偏差

1. **`pkg/httpx` 发现两处缺陷并修复**（计划只预见了 span 命名）：grpc-gateway 中间件里 `runtime.HTTPPathPattern` 恒取不到值（字符串形式的模板要到生成的 handler 内部才写入 context），HTTP 指标与访问日志的 `route` 标签在所有网关路由上都是 `unmatched`；`Tracing` 的 span 名在路由匹配前确定，恒为「方法 unmatched」。前者改为由 `runtime.HTTPPattern` 还原模板（`{name=*}` 规范化为 `{name}`），后者在内层返回后更新 span 名。`Tracing` 新增变参 `opts ...otelhttp.Option`，对现有调用方源码兼容。
2. **secret 注入方式**：compose 的 `environment` 来源 secret 不支持只读根文件系统的服务（`file is the sole supported option`）。改为 `make env` 根据 `.env` 生成 `deploy/compose/data/secrets/obsdemo_api_token`（`data/` 已被 git 忽略，目录 0700、文件 0644 以便容器内 65532 用户读取），compose 使用 `file` 来源。
3. **新增 `probe` 子命令与 Grafana 看板**：distroless 镜像没有 wget，healthcheck 需要二进制自带探测；看板便于在 Grafana 中手工点击 exemplar 跳转。`verify-obs` 还额外检查了看板与 service-graph（serviceMap）。
4. **`make build` 不包含示例服务**：release 工作流把 `bin/` 整体打包为发布物，示例服务不应进入发布物，因此只有 `make docker`（CI 构建校验）包含 `test/cmd/*`。
5. **Dockerfile 去掉 `go mod download`**：它在 `COPY . .` 之后执行，不提供层缓存收益，却会为 test 模块下载全部测试依赖；`go build` 只下载入口实际用到的模块。
6. **`make vuln` 未能在本机执行**：`vuln.go.dev` 返回 EOF（网络原因），见 2.3；CI 的 security job 照常执行。
7. README 路线图甘特图中 P0 改为已完成（实际用时 2 天）。
8. **未新增 `up-demo` 目标**（1.2 计划中列出）：`make up` 已纳入 demo profile 并在启动前构建示例服务镜像，单独的 `up-demo` 与之重复；改为新增 `docker-demo`（只构建示例服务镜像，供 `up` 依赖与单独使用）。
9. **审查后修复**：`observe` 的 panic 路径补记业务指标、span 错误状态与日志（不 recover，保留原始栈交由 grpcx Recover）；`verify-observability.sh` 的 `build_logs_query` 在取不到 `tracesToLogsV2.query` 时显式失败，避免空查询被判为通过、错误被报在下一项；`docker-build.sh` 新增 `INCLUDE_DEMO`，`PUSH=1` 时无参数构建默认跳过 `test/cmd/*`；`httpx.Tracing` 文档注释如实说明路由模板来源。

### 2.3 验证结果

全部在本 worktree 中执行，compose 使用独立项目名 `iot-p0acc` 与独立端口（`.env` 中整体偏移，避免与其他环境冲突）。

| 命令 | 结果 |
|---|---|
| `make tools` | 通过 |
| `make up`（infra + observability + demo） | 17 个常驻服务全部 healthy（含 obsdemo），`tdengine-init`、`s3-init` 成功；示例服务镜像先由 `docker-demo` 构建并通过只读根文件系统 / 非 root / 丢弃 capabilities 校验 |
| `make smoke` | 21 项全部通过 |
| `make verify-obs` | 15 项全部通过（最终一轮 trace_id `6908c4286b2405e2dcca3960f554e7ec`）：数据源 health 与关联配置、看板、30 个带 traceparent 的请求、gRPC / HTTP / 业务三个直方图的 exemplar 均命中本次请求、Tempo 中该 trace 含 `GET /api/v1/testing/public-echo/{message}` → `iot.testing.v1.EchoService/PublicEcho` → `obsdemo.PublicEcho`、按 `tracesToLogsV2` 模板在 Loki 中查到该 trace 的 2 条日志（HTTP 访问日志、业务日志）且 `trace_id` 字段一致、span-metrics 与 service-graph（`obsdemo → obsdemo`、`user → obsdemo`）已写入 Prometheus |
| `make e2e` | 通过：`TestSmokeDependencies`（14 个库、Valkey、NATS、TDengine、ZLMediaKit、8 个就绪端点含 obsdemo）、`TestObsDemoREST`（7 个用例） |
| `make ci` | 通过：lint（7 个模块 + tools，buf、api-linter、errcodes、archcheck、actionlint）、docs-lint（139 个 Mermaid 图）、`-race` 单测、脚本自测、覆盖率（pkg 96.10%，`pkg/httpx` 94.5%，`test/obsdemo` 87.3%）、变更行覆盖率 84.13%、gitleaks |
| `make test-integration` | 6 个模块全部通过（api、apps/iotctl、pkg、protocol、sdk/device-go、test），42 个包 |
| `make build` | 通过，产出 `bin/iotctl` |
| `make docker` | 通过，构建并校验 `iot-platform/iotctl`、`iot-platform/obsdemo` |
| `make license-check` | 通过 |
| `make vuln` | 未能执行：`govulncheck: fetching vulnerabilities: Get "https://vuln.go.dev/index/modules.json.gz": EOF`（本机网络）；本次没有新增第三方模块 |
| 清理 | `make clean-data CONFIRM=1`（`down -v --remove-orphans`），项目 `iot-p0acc` 的容器、卷、网络均为 0；删除本任务构建的 obsdemo 镜像 |

审查后修复的复验（全栈已清理，未重新拉起；改动不涉及 compose 与可观测栈配置）：

| 命令 | 结果 |
|---|---|
| `make ci` | 通过：`pkg` 覆盖率 96.11%，`test/obsdemo/echo.go` 100%，变更行覆盖率 85.40%，gitleaks 无泄漏 |
| `go test -race -count=1 -tags integration ./httpx/`（pkg）、`./obsdemo/`（test） | 通过 |
| `build_logs_query` 隔离验证（以桩函数替换 `gf`） | Grafana 请求失败、模板缺失（`null`）时均判失败，模板正常时生成 `{service_name="obsdemo"} \| trace_id="<id>"` 并通过 |
| `docker-build.sh` 的 `all_targets` 隔离验证 | `PUSH=0` 默认含 obsdemo；`PUSH=1` 默认不含；`INCLUDE_DEMO=0/1` 显式覆盖生效 |

新增依赖：无。`test/go.mod` 中新增的直接依赖（grpc-gateway、grpc、otel、prometheus client、cobra 等）都已在 `pkg` 模块的依赖图中，版本与 `pkg` 一致。

### 2.4 P0 验收报告

结论：**P0 的验收标准全部满足**；交接文档中的技术债除需要所有者决定的两项与按计划放到 P1 的两项外均已处理。

#### 2.4.1 设计文档 §10 P0 行

| 项 | 结论 | 证据 |
|---|---|---|
| 仓库骨架 | 完成 | 0001；`go.work` 6 个模块，archcheck 校验依赖矩阵 |
| 规范文档与 ADR（Mermaid） | 完成 | `docs/standards/` 18 篇；ADR-0001～0023；`make docs-lint` 校验 139 个 Mermaid 图 |
| 工具链；lint / buf / errors 插件 | 完成 | 0001、0003、0013；`make lint` 全绿（golangci-lint、buf、api-linter、errcodes、protoc-gen-go-errors） |
| pkg 基础库：app / conf / log / otelx / grpcx / errorx / idgen / clock | 完成 | 0002、0003 |
| pkg 基础库：db / cache（及 pagination） | 完成 | 0007，集成测试通过 |
| pkg 基础库：tdx | 完成 | 0008，集成测试通过 |
| pkg 基础库：mq / outbox / inbox / leader | 完成 | 0009（`pkg/mq/outbox`、`pkg/mq/inbox`、`pkg/leader`），集成测试通过 |
| pkg 基础库：crypto / authn / authz / egress（及 ratelimit） | 完成 | 0010、0011；obsdemo 实际组合使用了 authn + authz + grpcx |
| compose 依赖与可观测栈 | 完成 | 0006；本次 `make up` 17 个服务 healthy，`make smoke` 21 项通过 |
| GitHub Actions（含 docs-lint） | 完成（本地） | 0012：`.github/workflows/ci.yml`（lint / docs / test / integration / cover-diff / security / build）；仓库未推送，工作流尚未在 GitHub 上实际运行，见 2.4.4 |
| iotctl 骨架 | 完成 | 0018；`make build`、`make docker` 通过 |
| 技术验证①～④ | 完成 | ADR-0020、ADR-0021、ADR-0022、ADR-0019，均有实测数据与结论（见 2.4.2） |
| 验收：`make ci` 全绿 | 完成 | 2.3 |
| 验收：依赖全部 healthy | 完成 | `make up` + `make smoke` + `make e2e` |
| 验收：示例服务的指标、追踪、日志在 Grafana 中互相关联跳转 | 完成 | `make verify-obs` 15 项通过（全部经 Grafana 数据源代理，即跳转实际使用的路径）；看板 `iot-obsdemo` |
| 验收：四份验证报告写入 ADR | 完成 | 见 2.4.2 |

#### 2.4.2 0004 §3.5.1 P0 剩余任务

| 任务 | 结论 | 证据 |
|---|---|---|
| A 本地全栈 compose | 完成 | 0006；镜像版本按规格固定；本次验收复测通过 |
| B 数据访问库 | 完成 | 0007 |
| C TDengine 库 + 技术验证④ | 完成 | 0008、ADR-0019：STMT2 单节点 batch=1000、并发 8 约 200 万行/秒；部分列写入「未列出的列保留原值、绑定 NULL 的列被覆盖」的明确结论；LAST / CACHEMODEL、KEEP、负载下 ADD COLUMN、三副本故障切换均有实测 |
| D 消息库 | 完成 | 0009 |
| E 安全库 | 完成 | 0010、0011（`TokenVerifier` / `Authorizer` 已由 authn / authz 实现，obsdemo 中实际使用） |
| F CI 流水线 | 完成（本地） | 0012、0013 |
| G 构建与运行配套 | 完成 | 0018（Dockerfile、docker-build.sh、iotctl、`make seed` / `make e2e`）；示例服务由本次完成 |
| 技术验证① mochi | 完成 | 0017、ADR-0020：同步 / 批量异步提交在 PubAck 后回 PUBACK、故障注入零丢失、跨节点踢线（epoch + Lua CAS）、`OnQosComplete` 回执；结论为 fork 到 `third_party/`（P2 执行） |
| 技术验证② LwM2M | 完成 | 0015、ADR-0021：与 Leshan 2.0.0-M18 完成注册生命周期、读写执行观察、多种内容格式与 DTLS-PSK 互通 |
| 技术验证③ GB28181 | 完成 | 0016、ADR-0022：sipgo 注册（摘要认证）、目录、点播，ZLM 三种传输模式收流并输出可播放 HTTP-FLV |
| P0 总体验收 | 完成 | 本记录 |

#### 2.4.3 0004 §3.5.2 已知技术债与缺口

| # | 事项 | 结论 | 证据 / 原因 |
|---|---|---|---|
| 1 | forbidigo / ruleguard 拦截 biz panic、`time.Now`、goja、未经 egress 的出站 | 完成 | 0013（`.golangci.yml` 按路径限定的规则） |
| 2 | covercheck 按服务统计 biz 覆盖率 | 完成 | 0013（`*` 通配分组判定） |
| 3 | reason 全局唯一与 `docs/api/error-codes.md` | 完成 | 0013（`errcodes`，`make lint-proto` / `check-generated`） |
| 4 | 日志采样 | 完成 | 0013（`app.log.sampling`） |
| 5 | 生产环境默认密钥拒绝启动 | 完成（基础设施） | 0013（`conf` 的 `secret` 标签与 `CheckSecrets`）；obsdemo 已按此标注，P1 起各服务的配置照此标注 |
| 6 | `make e2e` / `seed` / `docker` / `up` 等不可用 | 完成 | 0006、0018；本次全部实际执行 |
| 7 | git-cliff 未纳入工具 | 完成 | 0012（`scripts/install-git-cliff.sh` 固定版本与 SHA-256，`make tools` 安装） |
| 8 | lefthook 默认未安装；钩子误拦 | 部分 | 误拦已在 0013 修复（`scripts/check-change-record-test.sh` 覆盖 amend 等场景）；钩子仍需 `make hooks` 手动安装，属设计如此 |
| 9 | LICENSE 未定 | 未做 | 需要仓库所有者决定 |
| 10 | SECURITY.md 安全邮箱为占位符 | 未做 | 需要仓库所有者提供 |
| 11 | `make vuln` / `license-check` 纳入 CI | 完成 | 0012：CI security job 执行 `make security`（govulncheck、gitleaks、go-licenses）与 trivy |
| 12 | 设备接入协议规范 | 完成 | 0014（`docs/protocol/device-protocol-v1.md`） |
| 13 | apigw OpenAPI 聚合与 Swagger UI；幂等键去重位置 | 未做 | 按计划在 P1 apigw 设计时确定 |
| 14 | `docs/design/*`、`docs/ops/*`、`docs/security/*` | 部分 | `docs/ops/` 已有本地环境、iotctl、容器镜像与 5 份基础设施 runbook；服务设计与安全文档随 P1 起各服务补齐 |

#### 2.4.4 需要仓库所有者决定的事项

1. **项目许可证**：仓库没有 LICENSE 文件，确定之前不得对外分发（README「许可证」一节）。
2. **安全联系邮箱**：`SECURITY.md` 中的 `security@example.com` 是占位地址，需要真实邮箱（可附 PGP 公钥）。
3. **接受 ADR**：ADR-0019～ADR-0023 的状态仍为「提议」，需要所有者确认后改为「已接受」；其中 ADR-0020 的决策「fork mochi-mqtt 到 `third_party/` 并 replace」影响 P2 的依赖与维护方式。
4. **0004 §3.5.3 的 8 项约定**（分页、长任务、错误枚举位置、资源命名、权限码动作、数据库账号划分、命名约定、ADR 状态）：已按此执行，请所有者确认或调整。
5. **远端仓库与 CI**：按约定只做本地提交，GitHub Actions 工作流从未在 GitHub 上实际运行；需要所有者决定何时推送并启用（Actions、Dependabot、CODEOWNERS、分支保护）。

#### 2.4.5 进入 P1 的前置条件

1. 所有者确认 2.4.4 的第 3、4 项（第 1、2 项不阻塞开发，但阻塞对外分发）。
2. 按设计文档 §10「执行方式」：冻结 P1 的 proto（iam、product、device、pki 与 apigw 路由）、事件 schema 与共享 pkg，完成各服务设计文档 `docs/design/<svc>.md`（含 Mermaid 图）。
3. 在 apigw 设计中确定 OpenAPI 聚合方式与幂等键去重位置（2.4.3 第 13 项）。
4. 首批服务沿用本次 obsdemo 的接入方式：HTTP 中间件顺序、`make verify-obs` 的检查方法、demo profile 约定（`docs/ops/local-environment.md` 第 9 节）。

### 2.5 遗留问题与后续事项

1. **通用探测子命令**：distroless 镜像的 healthcheck 需要二进制自带探测，obsdemo 自带 `probe`；首批服务落地时建议把它沉淀为 `pkg/app/cli` 的内置子命令，避免各服务重复实现。
2. **发布镜像范围**：`make docker` 无参数时包含 `test/cmd/*` 的示例服务（用于 CI 构建校验），`PUSH=1` 时默认跳过（`INCLUDE_DEMO=0`）；release 工作流补齐 images job 时仍建议显式列出发布的服务与应用。
3. **`make vuln`**：本机访问 `vuln.go.dev` 失败，未能在本地执行；可配置 `VULN_DB` 镜像，或以 CI 结果为准。
4. **Tempo 搜索中的根 span**：`verify-obs` 由 curl 携带 `traceparent` 发起请求，远端父 span 不存在，Tempo 搜索列表显示「root span not yet received」；按 trace_id 查询与跳转不受影响。
5. **`pkg/app` 缺少装配失败时的释放入口**：`obsdemo.New` 在 `app.New` 成功之后失败（端口冲突、指标注册、gRPC 服务端创建等）时只关闭已监听的端口，`app.New` 内部创建的 OTel exporter / TracerProvider 没有被关闭——`pkg/app` 目前只在 `Run` 结束时调用 `otelStop`，没有对外的 `Close`。进程随即退出时无实际影响，只有反复调用 `New` 的测试会残留 exporter goroutine。首批服务接入前给 `pkg/app` 增加 `Close`（调用 `otelStop`，供装配失败路径使用），由各服务装配代码在失败时调用。
6. **标准库 `ServeMux` 的路由模板**：`httpx.Metrics` / `Tracing` 依赖内层处理器调用 `SetRoute` 回填路由模板，目前只有 grpc-gateway 自动回填；直接使用 `http.ServeMux` 时 `r.Pattern` 只写在最内层请求副本上，外层看不到，route 为 `unmatched`。此为既有行为（非本次引入），本次只修正文档注释；如后续有非网关的 HTTP 路由，可提供包装 `ServeMux` 的辅助函数自动回填。
