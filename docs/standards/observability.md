# 可观测性规范

| 项目 | 内容 |
|---|---|
| 适用范围 | 所有服务与应用的指标、追踪、日志关联、健康检查，以及每个服务必须交付的看板、告警、SLO 与 runbook |
| 依据 | AGENTS.md §1、§9；设计文档 §3、§5.12；[ADR-0011 可观测性标准栈](../adr/0011-observability-standard-stack.md) |
| 门禁 | 代码评审；服务完成定义（[DoD](definition-of-done.md)）；P0 验收：示例服务的指标、追踪、日志能在 Grafana 中互相跳转 |
| 相关 | [日志规范](logging.md)、[错误码规范](error-codes.md)、[消息规范](messaging-nats.md)、[runbook 模板](../templates/runbook.md) |

## 1. 技术栈与数据流

| 领域 | 方案 |
|---|---|
| 埋点 | 指标：prometheus/client_golang（`pkg/metrics`，带 exemplar）；追踪：OpenTelemetry Go SDK（`pkg/otelx`）；日志：slog JSON（`pkg/log`，带 trace_id） |
| 采集 | OpenTelemetry Collector：DaemonSet agent 接收 OTLP、用 filelog 采集容器日志；gateway 做尾部采样 |
| 存储 | 指标 Prometheus + Thanos；日志 Loki；追踪 Tempo；后端均为 S3 |
| 告警 | PrometheusRule + Alertmanager（钉钉、企微、飞书、邮件）；SLO 用 Sloth 生成多窗口燃烧率告警 |
| 展示 | Grafana（看板即代码），打通 exemplar → 追踪 → 日志 |

```mermaid
flowchart LR
  subgraph pod["业务 Pod"]
    svc["服务进程<br/>pkg/metrics · pkg/otelx · pkg/log"]
  end
  svc -->|"/metrics（OpenMetrics，含 exemplar）"| prom["Prometheus"]
  svc -->|"OTLP traces"| agent["OTel Collector agent<br/>（DaemonSet）"]
  svc -->|"stdout JSON 日志"| agent
  agent -->|"traces"| gw["OTel Collector gateway<br/>尾部采样"]
  gw --> tempo[("Tempo")]
  agent -->|"logs（OTLP）"| loki[("Loki")]
  prom --> thanos[("Thanos")]
  prom -->|"告警规则"| am["Alertmanager"]
  am --> im["钉钉 · 企微 · 飞书 · 邮件"]
  thanos --> grafana["Grafana"]
  tempo --> grafana
  loki --> grafana
```

## 2. 指标

### 2.1 命名

- **OBS-01 必须**：自定义指标命名为 `iot_<子系统>_<名称>_<单位>`，遵循 Prometheus 命名规范：全小写 snake_case；子系统为服务名（`connector`、`processor`）或基础组件（`rpc`、`http`、`mq`、`db`、`tdx`、`cache`、`egress`）。
- **OBS-02 必须**：使用基本单位并写在名字末尾：`_seconds`、`_bytes`、`_ratio`；counter 以 `_total` 结尾；无量纲的 gauge 可以省略单位（`iot_connector_connections`）。禁止 `_ms`、`_kb`、`_percent`。
- **OBS-03 必须**：第三方库与运行时的标准指标保留原名（`go_*`、`process_*`），不加 `iot_` 前缀。

| 正确 | 错误 | 原因 |
|---|---|---|
| `iot_processor_process_duration_seconds` | `iot_processor_latency_ms` | 单位必须是基本单位 |
| `iot_connector_messages_received_total` | `iot_connector_msg_count` | counter 以 `_total` 结尾 |
| `iot_tdx_write_rows_total` | `tdengine_rows` | 缺少 `iot_` 前缀与子系统 |

### 2.2 标签与基数

- **OBS-10 必须**：标签取值必须有界。允许的标签示例：`rpc_service`、`rpc_method`、`code`、`reason`、`route`（路由模板）、`status`、`stream`、`consumer`、`partition`、`protocol`、`result`、`pool`。
- **OBS-11 禁止**：以下高基数值作为标签：`tenant_id`、`device_id`、`product_id`、`user_id`、`mid`、`request_id`、`trace_id`、实际 URL 路径、具体 subject、错误消息文本、IP 地址。租户维度的用量统计属于计量功能，写入 TDengine `usage` 表，不进 Prometheus。
- **OBS-12 必须**：单个指标在单个实例上的序列数不超过 1000；新增标签需要在评审中估算基数。
- **OBS-13 必须**：指标在组件结构体中声明，注册到 `pkg/metrics` 为本应用创建的 Registry（`metrics.NewRegistry(service)`，已预置 Go 运行时、进程指标与 `iot_build_info`，经 `app.Metrics()` 取得）；禁止使用全局默认注册表（见 [Go 编码规范](go-coding.md) GO-72）。

### 2.3 必备指标

**RED（每个服务的入口）**：由 `pkg/grpcx`（go-grpc-middleware 的标准 gRPC 指标，保留 `grpc_` 原名）、`pkg/httpx`、`pkg/mq`（规划中）统一提供，业务代码无需重复实现。按 reason 统计的错误计数为规划项，目前 reason 维度通过边界日志的 `error_reason` 聚合。

| 指标 | 类型 | 标签 |
|---|---|---|
| `grpc_server_started_total`、`grpc_server_handled_total` | counter | `grpc_type`、`grpc_service`、`grpc_method`（handled 另有 `grpc_code`） |
| `grpc_server_handling_seconds` | histogram（带 exemplar） | `grpc_type`、`grpc_service`、`grpc_method` |
| `iot_http_requests_total` | counter | `method`、`route`、`code`（HTTP 状态码），常量标签 `server` |
| `iot_http_request_duration_seconds` | histogram | `method`、`route`，常量标签 `server` |
| `iot_mq_messages_handled_total` | counter | `consumer`、`result`（`ack` / `nak` / `term` / `dlq` / `skipped`） |
| `iot_mq_handler_duration_seconds` | histogram（带 exemplar） | `consumer` |
| `iot_mq_consumer_pending_messages` | gauge | `stream`、`consumer` |

`pkg/mq` 的完整指标清单（重投、DLQ、发布、outbox 延迟、有效缓冲时长）见 [消息规范](messaging-nats.md) MQ-72。

**USE（资源）**：连接池（`iot_db_pool_*`、Valkey 连接）、goroutine 与内存（`go_*`）、队列与积压、文件句柄（`process_*`）。

**业务指标**（设计文档 §5.12）：

| 领域 | 示例指标 |
|---|---|
| 接入 | `iot_connector_connections`、`iot_connector_connects_total{result}`、`iot_connector_messages_received_total{protocol}` |
| 处理 | `iot_processor_process_duration_seconds`、`iot_processor_messages_total{result}` |
| 存储写入 | `iot_tdx_write_rows_total`、`iot_tdx_write_duration_seconds`、`iot_tdx_schema_ddl_total` |
| 脚本 | `iot_script_exec_duration_seconds{pool}`、`iot_script_exec_failures_total{pool,reason}` |
| 指令与任务 | `iot_command_rtt_seconds`、`iot_command_results_total{result}`、Job / OTA 执行进度 |
| 定时器 | `iot_scheduler_timers_pending`、`iot_scheduler_fire_delay_seconds` |
| 出站 | `iot_egress_requests_total{result}`、`iot_egress_blocked_total{reason}` |
| 鉴权与限流 | `iot_authz_decisions_total{result}`、`iot_authz_cache_requests_total{result}`、`iot_ratelimit_requests_total{limiter,result}` |
| 身份与访问（iam） | `iot_iam_login_attempts_total{result,platform}`、`iot_iam_password_hash_inflight`、`iot_iam_token_refresh_total{result}`、`iot_iam_audit_records_total{result}`（完整清单见下文「iam 业务指标」） |

- **OBS-14 必须**：延迟类 histogram 默认使用 `metrics.DurationBuckets`（gRPC、HTTP 标准指标同样使用）；数据面的处理延迟根据 SLO（P99 < 1s）在 1s 附近加密桶；自定义桶在指标的帮助文本中说明。
- **OBS-15 必须**：消费积压指标是扩缩容的依据（KEDA 按 NATS 积压扩缩 processor、data-writer 等），必须准确、及时。

#### iam 业务指标

iam 的业务指标注册到 `app.Metrics()`，子系统为 `iam`，标签有界，不含租户与用户（[iam 设计文档](../design/iam.md) §15）。看板 `iot-iam.json`、告警 `iam.rules.yaml` 只使用本表与 pkg 提供的指标。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_iam_login_attempts_total` | counter | `result`（`succeeded` / `failed` / `locked` / `captcha_required` / `captcha_invalid` / `rate_limited` / `password_expired` / `denied` / `unavailable`）、`platform`（`true` / `false`） | 登录结果；`platform` 表示是否平台租户 |
| `iot_iam_login_db_locked_total` | counter | — | 库内锁定期内被拒的尝试（Valkey 锁标记缺失时的兜底） |
| `iot_iam_valkey_fallbacks_total` | counter | `component`（`rate_limit` / `login_state`） | Valkey 不可用（含单次调用超过 250ms）时限流或登录状态降级的次数；Valkey 不计入就绪，这是观测降级的唯一信号 |
| `iot_iam_login_duration_seconds` | histogram（带 exemplar） | `result` | 登录耗时，含 argon2id |
| `iot_iam_password_hash_duration_seconds` | histogram | `op`（`hash` / `verify`） | argon2id 计算耗时 |
| `iot_iam_password_hash_inflight` | gauge | — | 并发中的 argon2id 计算数 |
| `iot_iam_password_hash_max_concurrency` | gauge | — | 配置的 argon2id 并发上限（`password.max_concurrency`）；与 `inflight` 相除得到并发占用率 |
| `iot_iam_tokens_issued_total` | counter | `kind`（`access` / `refresh`） | 令牌签发量 |
| `iot_iam_token_refresh_total` | counter | `result`（`rotated` / `grace_reissued` / `reused` / `invalid`） | 刷新结果；`reused` 表示 refresh token 重放 |
| `iot_iam_sessions_revoked_total` | counter | `reason` | 会话吊销 |
| `iot_iam_perm_version_bumps_total` | counter | `reason`、`version`（`perm` / `org_tree` / `user`） | 三类版本递增 |
| `iot_iam_access_key_resolves_total` | counter | `result`（`found` / `not_found` / `denied`） | AK 解析 |
| `iot_iam_expired_access_keys_deleted_total` | counter | — | 过期访问密钥清理删除的密钥数 |
| `iot_iam_internal_calls_total` | counter | `caller`（登记的服务名或 `unknown`）、`method`（完整 gRPC 方法名）、`result`（`allowed` / `denied`） | 服务主体调用内部接口的结果 |
| `iot_iam_platform_admin_logins_total` | counter | — | 平台超级管理员登录成功次数（MFA 补偿控制） |
| `iot_iam_catalog_syncs_total` | counter | `result`（`updated` / `skipped` / `error`） | 平台目录逐租户同步 |
| `iot_iam_audit_mirrors_total` | counter | — | 写入平台租户的跨租户审计副本数 |
| `iot_iam_audit_records_total` | counter | `result`（`inserted` / `duplicate` / `duplicate_tenant_mismatch` / `rejected`） | 审计落库结果 |
| `iot_iam_data_scope_truncated_total` | counter | — | 数据范围合成超限或无法表达而收窄的次数 |
| `iot_iam_login_state_cleanup_failures_total` | counter | — | 删除用户后清理 Valkey 中该登录名的失败计数与锁标记失败的次数 |
| `iot_iam_orphan_deks_deleted_total` | counter | — | `iam dek rewrap` 删除的孤儿 DEK 数 |

- `iot_iam_orphan_deks_deleted_total` 只由一次性 CLI 进程（`iam dek rewrap`）递增；serve 进程同样注册该计数器，Prometheus 采集到的值恒为 0，不用于看板与告警；删除数量以命令输出与审计新值 `orphans_deleted` 为准。
- 告警按「增长」判断的固定标签组合在 iam 启动时预先输出为 0：`login_attempts{platform="true",result="failed"|"locked"}`、`access_key_resolves{result="denied"}`、`audit_records{result="duplicate_tenant_mismatch"}`，以及登记调用方与 `unknown` × `InternalService` 各方法的 `internal_calls{result="denied"}`。
- iam 依赖的 pkg 指标：`grpc_server_*`（服务名为 `iot.iam.v1.<Service>`）、`iot_db_*`（含 `iot_db_partman_*`）、`iot_mq_*`（含 outbox，`svc="iam"`；审计消费者 `consumer="iam-audit"`）、`iot_cache_*`、`iot_authz_*`、`iot_ratelimit_*`、`iot_leader_*`。

### 2.4 exemplar

- **OBS-20 必须**：延迟 histogram 与关键计数器通过 `metrics.ObserveCtx` / `metrics.AddCtx` 记录：当前 span 已采样时自动附带 `trace_id` exemplar；`metrics.Handler` 以 OpenMetrics 格式输出 `/metrics`（否则 exemplar 不会暴露）。
- HTTP 入口的中间件顺序为 `RequestID → Tracing → Metrics → AccessLog → Recover`：`Tracing` 在外层先创建 span，`Metrics` 才能为 `iot_http_*` 附带 exemplar，访问日志才带 `trace_id`（`pkg/httpx` 的 `Tracing` 文档注释，示例见 `test/obsdemo`）。
- Prometheus 开启 `exemplar-storage`，Grafana 的 Prometheus 数据源配置 exemplar 跳转到 Tempo。

## 3. 追踪

### 3.1 初始化与传播

- **OBS-30 必须**：追踪由 `pkg/otelx` 初始化（`otelx.Setup`，由 `pkg/app` 调用）：OTLP 导出到节点上的 Collector agent，批量处理器，父级采样 + 比例采样；资源属性包含服务名、版本与环境，Kubernetes 属性由 Collector 补充。配置位于 `app.telemetry`（`enabled`、`sample_ratio`、`export_timeout`），代码默认关闭、比例 0.1，各环境按第 3.3 节配置。
- **OBS-31 必须**：传播器为 W3C TraceContext + Baggage。gRPC 用 otelgrpc stats handler，HTTP 用 otelhttp，NATS 由 `pkg/mq` 在消息头中注入与提取 `traceparent`、`tracestate`，一条设备消息可以从接入一路追到外部 sink。
- **OBS-32 必须**：outbox 记录在写入时保存当前的 `traceparent`，relay 发布时带上，保证异步链路不断。
- **OBS-33 禁止**：在 baggage 中放敏感数据；经 `pkg/egress` 发往外部系统的请求不传播 baggage。

### 3.2 span 规范

- **OBS-40 必须**：span 名低基数：gRPC 为完整方法名（`iot.device.v1.DeviceService/GetDevice`）；HTTP 为「方法 + 路由模板」（`GET /api/v1/devices/{id}`）；消息为「操作 + stream 或 subject 模板」（`publish iot.up.{p}`、`process EVENTS`）；内部操作为 `<包>.<操作>`（`tdx.WriteBatch`）。
- **OBS-41 必须**：业务上下文用属性表达，统一前缀 `iot.`：`iot.tenant_id`、`iot.device_id`、`iot.product_id`、`iot.mid`；其他属性遵循 OpenTelemetry 语义约定（`rpc.*`、`http.*`、`messaging.*`、`db.*`）。
- **OBS-42 必须**：错误时设置 span 状态为 Error 并记录 `code`、`reason`；预期内的业务失败（如 `NOT_FOUND`）不标记为 Error。
- **OBS-43 必须**：批量消费时为每个批次创建 span，并用 span link 关联批内各消息的上游上下文；不要把整批挂到某一条消息的 trace 下。

### 3.3 采样

| 流量 | SDK 头部采样 | Collector 尾部采样 |
|---|---|---|
| 管理面（北向 API、服务间 gRPC，低频） | `app.telemetry.sample_ratio = 1.0`（父级采样 + 比例采样）：全部送到 Collector | 错误全保留、慢请求（默认 > 1s）全保留、其余按比例保留（默认 10%） |
| 设备数据面（10 万 msg/s 级） | connector 为设备消息开启 root trace 时按比例采样（默认 1%，可配置）；产品或设备开启调试时强制采样；下游服务 `ParentBased` 跟随 | 同上，作用于已采样的部分 |

- 默认比例以压测结果校准，在配置中调整，不改代码。
- 未被采样的设备消息仍可通过指标、日志和产品功能「按 mid 查全链路」（TDengine `msg_log`）排查。

尾部采样策略示例（`deploy/observability/otel` 中 gateway 的配置，随可观测性部署改动记录落地）：

```yaml
processors:
  tail_sampling:
    decision_wait: 10s
    policies:
      - name: errors
        type: status_code
        status_code:
          status_codes: [ERROR]
      - name: slow
        type: latency
        latency:
          threshold_ms: 1000
      - name: baseline
        type: probabilistic
        probabilistic:
          sampling_percentage: 10
```

## 4. 日志关联

- 日志中的 `trace_id`、`span_id` 由 `pkg/log` 从 ctx 自动注入（见 [日志规范](logging.md)）。
- Grafana 中配置三向跳转：Prometheus exemplar → Tempo；Tempo → Loki（按 `trace_id` 过滤）；Loki → Tempo（派生字段匹配 `trace_id`）。
- **OBS-50 必须**：每个服务在 P0 骨架阶段就验证这条链路：任取一个请求，能从指标 exemplar 跳到追踪，再跳到日志。

## 5. 健康检查与管理端口

每个进程由 `pkg/app` 在独立的管理端口（`app.admin.addr`，默认 `:9090`，不对集群外暴露）提供：

| 端点 | 用途 | 规则 |
|---|---|---|
| `/healthz` | 存活探针 | 只检查进程自身是否卡死（如主循环心跳），**不检查外部依赖**，避免依赖故障引发全量重启 |
| `/readyz` | 就绪探针 | 检查提供服务所需的依赖（数据库连接池、NATS 连接、必需的缓存），每项检查带超时；启动完成前与优雅退出时返回不可用 |
| `/metrics` | Prometheus 抓取 | OpenMetrics 格式 |
| `/buildinfo` | 版本信息 | 版本、提交、构建时间 |
| `/loglevel` | 查看与动态调整日志级别 | `GET` 查询、`PUT` 修改；只在排障期间临时调高 |
| `/debug/pprof/*` | 性能剖析 | 默认关闭；`app.admin.enable_pprof` 开启，只在内部网络访问 |

- **OBS-60 必须**：健康检查注册到 `pkg/health` 的注册表（`app.Health()`，`health.Func(name, fn)`），每项检查的超时不超过 1 秒，结果短时缓存；`/readyz` 失败时在响应体中列出失败项（不含敏感信息）。
- **OBS-61 必须**：收到 SIGTERM 后先把就绪置为不可用，等待摘流（`app.shutdown.drain_delay`，默认 5 秒），再停止组件、完成在途请求，并在 `app.shutdown.timeout`（默认 30 秒）内按登记的逆序执行清理。
- **OBS-62 必须**：gRPC 服务注册标准健康检查服务 `grpc.health.v1.Health`（`pkg/grpcx` 已内置并设为匿名可访问），状态与 `/readyz` 一致，供服务网格与客户端负载均衡使用。

Kubernetes 探针示例（管理端口名为 `admin`）：

```yaml
livenessProbe:
  httpGet:
    path: /healthz
    port: admin
  periodSeconds: 10
  failureThreshold: 3
readinessProbe:
  httpGet:
    path: /readyz
    port: admin
  periodSeconds: 5
  failureThreshold: 2
startupProbe:
  httpGet:
    path: /healthz
    port: admin
  periodSeconds: 2
  failureThreshold: 30
```

## 6. 每个服务必须交付的内容

| 交付物 | 位置（随部署相关改动记录落地） | 要求 |
|---|---|---|
| Grafana 看板 | `deploy/observability/grafana/dashboards/iot-<svc>.json` | 看板即代码；`uid` 固定为 `iot-<svc>`；分区：概览（RED）、依赖、运行时、业务；变量只用环境、命名空间、实例，不提供租户变量 |
| 告警规则 | `deploy/observability/prometheus/rules/<svc>.rules.yaml` | 见 6.1；Helm Chart 将其包装为 PrometheusRule |
| SLO | `deploy/observability/slo/<svc>.yaml`（Sloth 规格） | 生成的规则文件 `<svc>.slo.rules.yaml` 不手改 |
| runbook | `docs/ops/runbooks/<svc>/<告警名 kebab-case>.md` | 每条告警一份，使用 [runbook 模板](../templates/runbook.md) |

### 6.1 告警规则

- **OBS-70 必须**：告警名为 `Iot<服务><症状>` 的 UpperCamelCase，如 `IotProcessorConsumerLagHigh`、`IotApigwAvailabilityBudgetBurn`。
- **OBS-71 必须**：每条告警带标签 `severity`（`critical` / `warning` / `info`）与 `service`，注解 `summary`、`description`（中文，含当前值）与 `runbook_url`。`runbook_url` 为文档站地址加仓库内路径；文档站建立之前写仓库相对路径（如下例）。
- **OBS-72 必须**：每条告警都可操作且有 runbook；没有处置动作的信号放到看板，不做告警。
- **OBS-73 必须**：优先基于症状告警（SLO 燃烧率、错误率、延迟、积压）；原因类告警只保留能提前预警的（磁盘、证书到期、连接池耗尽）。
- **OBS-74 必须**：设置合理的 `for` 持续时间，避免抖动；同一问题只触发一条主告警，其余通过 Alertmanager 抑制。

| severity | 含义 | 通知方式 |
|---|---|---|
| `critical` | 正在影响用户或数据，需要立即处理 | 值班电话 / 即时通知，全天候 |
| `warning` | 存在风险或部分降级，当日处理 | 团队群通知 |
| `info` | 供参考 | 不通知，只在看板展示 |

```yaml
groups:
  - name: iot-processor
    rules:
      - alert: IotProcessorConsumerLagHigh
        expr: max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="processor-uplink"}) > 100000
        for: 10m
        labels:
          severity: warning
          service: processor
        annotations:
          summary: "processor 消费积压过高"
          description: "{{ $labels.stream }} 积压 {{ $value }} 条，已持续 10 分钟"
          runbook_url: "docs/ops/runbooks/processor/iot-processor-consumer-lag-high.md"
```

### 6.2 SLO

- **OBS-80 必须**：每个对外提供能力的服务至少定义可用性 SLO；数据面服务另外定义延迟 SLO（设计文档 §11：处理延迟 P99 < 1s）。
- **OBS-81 必须**：SLO 用 Sloth 规格编写，生成多窗口、多燃烧率告警（page 对应 `critical`，ticket 对应 `warning`），错误预算消耗情况在看板展示。

```yaml
version: "prometheus/v1"
service: "processor"
labels:
  team: platform
slos:
  - name: "process-latency"
    objective: 99
    description: "设备消息从拉取到发布事件的耗时在 1 秒以内的比例"
    sli:
      events:
        error_query: >-
          sum(rate(iot_processor_process_duration_seconds_count[{{.window}}]))
          - sum(rate(iot_processor_process_duration_seconds_bucket{le="1"}[{{.window}}]))
        total_query: sum(rate(iot_processor_process_duration_seconds_count[{{.window}}]))
    alerting:
      name: IotProcessorLatencyBudgetBurn
      labels:
        service: processor
      annotations:
        runbook_url: "docs/ops/runbooks/processor/iot-processor-latency-budget-burn.md"
      page_alert:
        labels:
          severity: critical
      ticket_alert:
        labels:
          severity: warning
```

### 6.3 记录规则

- **OBS-90 推荐**：看板与告警中重复使用的复杂表达式提取为记录规则，命名 `<聚合层级>:<指标>:<操作>`，如 `grpc_method:grpc_server_handled:rate5m`。

## 7. 性能剖析

- 默认通过管理端口的 pprof 按需剖析（需显式开启）；Pyroscope 持续剖析为可选项，接入时在改动记录中评估开销。

## 8. 评审检查要点

- [ ] 新增指标命名、单位、标签符合第 2 节，未使用高基数标签
- [ ] 入口使用 `pkg/grpcx`、`pkg/httpx`、`pkg/mq` 的标准埋点；延迟 histogram 带 exemplar
- [ ] ctx 在异步边界（NATS、outbox、后台任务）正确传播 trace 上下文
- [ ] `/healthz` 不检查外部依赖；`/readyz` 覆盖关键依赖且带超时
- [ ] 新增或变更的告警有 runbook、severity 与 `runbook_url`；SLO 与看板同步更新
