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
| `iot_http_request_duration_seconds` | histogram | `method`、`route`（入口使用 `httpx.WithDurationRouteWildcard` 时固定为 `*`，按 RPC 的延迟看后端的 `grpc_server_handling_seconds`），常量标签 `server` |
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
| 实时推送 | `iot_push_connections`、`iot_push_dropped_total{reason}`（P2 数据面的完整清单见下文「P2 数据面业务指标」） |
| 出站 | `iot_egress_requests_total{result}`、`iot_egress_blocked_total{reason}` |
| 鉴权与限流 | `iot_authz_decisions_total{result}`、`iot_authz_cache_requests_total{result}`、`iot_ratelimit_requests_total{limiter,result}` |
| 身份与访问（iam） | `iot_iam_login_attempts_total{result,platform}`、`iot_iam_password_hash_inflight`、`iot_iam_token_refresh_total{result}`、`iot_iam_audit_records_total{result}`（完整清单见下文「iam 业务指标」） |
| 产品与物模型（product） | `iot_product_tsl_publishes_total{result}`、`iot_product_tsl_row_budget_ratio`、`iot_product_internal_calls_total{caller,method,result}`、`iot_productclient_revision_regressions_total`（完整清单见下文「product 业务指标」） |
| 设备与分组（device） | `iot_device_status_events_total{result}`、`iot_device_internal_calls_total{caller,method,result}`、`iot_device_tasks_total{kind,result}` 等，完整清单见下文 |

- **OBS-14 必须**：延迟类 histogram 默认使用 `metrics.DurationBuckets`（gRPC、HTTP 标准指标同样使用）；数据面的处理延迟根据 SLO（P99 < 1s）在 1s 附近加密桶；自定义桶在指标的帮助文本中说明。
- **OBS-15 必须**：消费积压指标是扩缩容的依据（KEDA 按 NATS 积压扩缩 processor、data-writer 等），必须准确、及时。

**pkg 提供的认证、缓存与广播指标**（`pkg/mq` 的完整清单见 [消息规范](messaging-nats.md) MQ-72）：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_authn_jwks_fetches_total` | counter | `result`（`success` / `error`） | `authn.RemoteJWKS` 拉取远程 JWKS 的次数（`WithRemoteJWKSMetrics`），两个结果在注册时预置 0 |
| `iot_authn_jwks_last_success_timestamp_seconds` | gauge | — | 最近一次成功拉取的 Unix 时间（秒），从未成功为 0；用于 JWKS 陈旧告警 |
| `iot_<子系统>_broadcast_messages_total` | counter | `subject`、`result`（`applied` / `ignored` / `invalid`） | 缓存失效广播组件 `pkg/mq/broadcast` 的处理次数；子系统由使用方给出：`iamclient`（`iamclient.Broadcast`，iam 缓存失效广播）、`productclient`（`productclient.Broadcast`，产品缓存失效广播，product T5） |
| `iot_<子系统>_broadcast_resets_total` | counter | `subject`、`reason`（`reconnected` / `slow_consumer`） | 同上组件因 NATS 重连或 slow consumer 重置本地缓存的次数 |
| `iot_cache_pool_total_conns`、`iot_cache_pool_idle_conns`、`iot_cache_pool_pending_requests` | gauge | `pool`（`cache.WithName`，如 `valkey`、`valkey-state-writer`） | Valkey 连接池现状（抓取时读取 go-redis 统计） |
| `iot_cache_pool_hits_total`、`iot_cache_pool_misses_total`、`iot_cache_pool_timeouts_total`、`iot_cache_pool_waits_total`、`iot_cache_pool_wait_duration_seconds_total`、`iot_cache_pool_stale_conns_total`、`iot_cache_pool_unusable_total` | counter | `pool` | 连接池取连接的命中、未命中、超时、等待与淘汰 |
| `iot_mq_consumer_ensure_errors_total` | counter | `consumer` | durable 确保（查询 stream 或 durable、缺口回调、创建或更新）失败的次数，失败后按 1s～30s 退避重试；注册 consumer 时预置 0 |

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

#### apigw 业务指标

apigw 的业务指标在 `services/apigw/internal/data/metrics.go` 集中定义并注册到 `app.Metrics()`，子系统为 `apigw`，标签有界，不含租户、用户、AK 与 IP（[apigw 设计文档](../design/apigw.md) §14）；按租户定位使用访问日志的 `tenant_id` 与 `idempotency` 字段。看板 `iot-apigw.json`、告警 `apigw.rules.yaml` 只使用本表与 pkg 提供的指标。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_apigw_auth_requests_total` | counter | `auth`（`jwt` / `aksk` / `anonymous`，与访问日志 `auth` 同名同值）、`result`（`ok` / `missing` / `token_invalid` / `token_expired` / `session_revoked` / `refresh_required` / `tenant_disabled` / `tenant_mismatch` / `tenant_not_found` / `tenant_unknown` / `signature_invalid` / `signature_expired` / `nonce_replayed` / `ip_denied` / `unavailable`） | 认证结果；限流拒绝不计入 |
| `iot_apigw_auth_duration_seconds` | histogram（带 exemplar） | `auth` | 认证中间件耗时（含 Valkey 往返与 AK 回源），`metrics.DurationBuckets` |
| `iot_apigw_principal_tokens_issued_total` | counter | `audience`（`iam` / `internal`）、`type`（`user` / `app` / `service`）、`result`（`ok` / `error`） | 内部主体令牌签发 |
| `iot_apigw_outbound_token_errors_total` | counter | `reason`（`no_auth_result`） | 出站调用没有认证结果而拒绝签发（实现缺陷） |
| `iot_apigw_revocation_events_total` | counter | `kind`（`session` / `user_version`）、`result`（`applied` / `expired` / `invalid` / `error`） | 吊销事件；`expired` 为超过 `revocation.entry_ttl` 后跳过 |
| `iot_apigw_revocation_lag_seconds` | histogram | — | 会话吊销与 uv 生效延迟（应用时刻 − `occur_time`）；自定义桶 0.1、0.25、0.5、1、2、5、10、30、60、300、1200 秒（OBS-14）：目标 P99 ≤ 5 秒，上端覆盖 `revocation.entry_ttl`（20 分钟），晚到的事件也能落进有限的桶 |
| `iot_apigw_revocation_epoch_resets_total` | counter | `reason`（`missing` / `consumer_gap` / `dlq` / `manual`） | 吊销表纪元写入；`manual` 只在 `apigw revocation reset-epoch` 子命令进程内计数 |
| `iot_apigw_tenant_state_events_total` | counter | `result`（`applied` / `stale` / `rejected_jump` / `invalid` / `error`） | 租户状态事件合并 |
| `iot_apigw_tenant_state_lag_seconds` | histogram | — | 租户状态生效延迟（Valkey 写入成功时刻 − `occur_time`，只观测 `applied`）；桶与说明同 `iot_apigw_revocation_lag_seconds` |
| `iot_apigw_tenant_state_rebuilds_total` | counter | `trigger`（`startup` / `unsynced` / `unknown_tenant` / `version_jump` / `dlq` / `resync`）、`result`（`ok` / `error` / `lost`） | 租户状态表全量重建；`lost` 为重建中途表被删除 |
| `iot_apigw_tenant_state_rebuild_duration_seconds` | histogram | — | 全量重建耗时，`metrics.DurationBuckets` |
| `iot_apigw_state_store_errors_total` | counter | `op`（`read` / `write`） | Valkey 状态读写失败、超时或 `WAITAOF` 计数不足（fail closed 的信号） |
| `iot_apigw_access_key_cache_requests_total` | counter | `result`（`hit` / `miss`） | AK 缓存查询 |
| `iot_apigw_access_key_cache_entries` | gauge | — | AK 缓存当前条目数 |
| `iot_apigw_access_key_cache_invalidations_total` | counter | `scope`（`keys` / `tenant` / `all`） | AK 缓存广播失效 |
| `iot_apigw_access_key_resolves_total` | counter | `result`（`found` / `not_found` / `unavailable` / `error` / `precheck_rejected` / `throttled`） | AK 回源 iam；`precheck_rejected` 为租户段预过滤拒绝，`throttled` 为超过每副本全局限额 |
| `iot_apigw_idempotency_requests_total` | counter | `result`（`acquired` / `replayed` / `in_progress` / `mismatch` / `not_replayable` / `outcome_unknown` / `released` / `unknown` / `too_large` / `over_quota` / `bytes_over_quota` / `record_failed` / `unavailable`） | 幂等处理结果（访问日志 `idempotency` 字段同值） |
| `iot_apigw_delegation_audit_total` | counter | `result`（`ok` / `error`） | 代租户审计发布（ADR-0032） |
| `iot_apigw_ratelimit_fallbacks_total` | counter | `limiter`（`apigw_<层>`） | 限流因 Valkey 故障降级到进程内 |

- 告警按「增长」判断的固定标签组合在 apigw 启动时预先输出为 0：`auth_requests{auth="jwt"|"aksk", result="unavailable"|"tenant_unknown"}`、`outbound_token_errors{reason="no_auth_result"}`、`state_store_errors{op}`、`access_key_resolves{result="unavailable"|"throttled"}`、`revocation_epoch_resets{reason}`、`tenant_state_events{result="rejected_jump"}`、各 `trigger` 的 `tenant_state_rebuilds{result="error"|"lost"}`、`idempotency_requests{result="record_failed"|"over_quota"|"bytes_over_quota"}`、`delegation_audit{result="error"}`。
- 北向 HTTP 指标：`iot_http_requests_total` 与 `iot_http_request_duration_seconds` 的常量标签为 `server="api"`；耗时使用北向专用桶 0.005～5 秒（10 个桶，经 `httpx.WithDurationBuckets`，保留 1 秒桶供延迟 SLI 使用）。其他服务同样输出这两个指标，告警与看板按抓取任务附加的 `service="apigw"` 过滤。
- apigw 依赖的 pkg 指标：`iot_http_*`、`iot_ratelimit_requests_total{limiter="apigw_*"}`（含 AK 回源限额 `apigw_akres`、`apigw_akres_global`）、`iot_authn_jwks_*`、`iot_iamclient_broadcast_*`、`iot_mq_*`（`svc="apigw"`；消费者 `consumer="apigw-dom-token"`、`"apigw-dom-tenant"`）、`iot_cache_pool_*`（`pool="valkey"`、`"valkey-state-writer"`）。gRPC 客户端由 otelgrpc 只生成追踪，没有 Prometheus 指标；iam 后端延迟以 iam 的 `grpc_server_handling_seconds` 观测。

#### product 业务指标

product 的业务指标在 `services/product/internal/data/metrics.go` 集中定义并注册到 `app.Metrics()`，子系统为 `product`，标签有界，不含租户与产品（[product 设计文档](../design/product.md) §15）；按租户定位使用审计与日志。看板 `iot-product.json`、告警 `product.rules.yaml` 只使用本表、下文 `pkg/productclient` 的指标与 pkg 提供的指标。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_product_tsl_publishes_total` | counter | `result`（`published` / `invalid` / `incompatible` / `budget_exceeded` / `warnings_not_acknowledged` / `unchanged` / `conflict` / `quota_exceeded`） | 物模型发布结果 |
| `iot_product_tsl_publish_duration_seconds` | histogram（带 exemplar） | — | 发布事务耗时（含解析与规划），`metrics.DurationBuckets` |
| `iot_product_tsl_row_budget_ratio` | histogram | — | 发布后累积行长 ÷ 40960；比例桶 0.1～1.0（10 个，OBS-14 自定义桶） |
| `iot_product_tenant_tsl_usage_ratio` | histogram | — | 每次写入草稿或版本后，该租户物模型存储计费字节 ÷ `quota.tsl_bytes_per_tenant`；桶同上 |
| `iot_product_quota_rejections_total` | counter | `quota`（`products_per_tenant` / `tsl_bytes_per_tenant` / `topic_classes_per_product` / `thing_model_versions_per_product`） | 配额拒绝次数 |
| `iot_product_internal_calls_total` | counter | `caller`（登记的服务名或 `unknown`）、`method`（完整 gRPC 方法名）、`result`（`allowed` / `denied`） | 服务主体调用内部接口的判定结果（与 iam 同构） |
| `iot_product_signature_verifications_total` | counter | `result`（`valid` / `invalid` / `disabled`） | 动态注册签名校验 |
| `iot_product_secret_operations_total` | counter | `op`（`reveal` / `reset`） | `productSecret` 的查看与重置 |
| `iot_product_key_collisions_total` | counter | — | `productKey` 生成冲突（正常恒为 0） |

- 告警与看板按「增长」判断的固定标签组合在 product 启动时预先输出为 0：`tsl_publishes{result}`、`quota_rejections{quota}`、`signature_verifications{result}`、`secret_operations{op}` 的全部取值，以及登记调用方与 `unknown` × `InternalService` 各方法的 `internal_calls{result="denied"}`；`key_collisions` 无标签，注册即为 0。
- product 依赖的 pkg 指标：`grpc_server_*`（服务名为 `iot.product.v1.<Service>`；内部接口为 `iot.product.v1.InternalService`）、`iot_db_*`（`pool="postgres"` 为业务池，`"postgres-dek"` 为 DEKStore 的小连接池）、`iot_mq_*`（含 outbox，`svc="product"`；product 没有 durable consumer）、`iot_authz_*`、`iot_iamclient_broadcast_*`（iam 权限广播）、`iot_leader_*`（`election="outbox.product"`）、`iot_ratelimit_requests_total{limiter="product_tsl_compute" | "product_tsl_publish"}`（`ratelimit.Instrument`，按租户、每副本）。

**`pkg/productclient` 指标**（由使用产品缓存的下游服务注册到各自的 `app.Metrics()`：device（P1）、connector、processor、command、data、script（P2）；product 自身不注册）：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_productclient_revision_regressions_total` | counter | — | 重新回源的结果仍小于回源开始时的已观测 `revision`、以权威结果为准的次数（主库切换、PITR 或伪造的广播，product 设计第 6.3 节）；告警 `IotProductClientRevisionRegression` 按抓取任务 `job` 汇总 |
| `iot_productclient_refreshes_total` | counter | `result`（`success`（含产品已不存在）/ `error`（条目在 TTL 内沿用旧值）） | 重连或 slow consumer 后待复核条目的后台限速刷新；两个结果在注册时预置 0 |
| `iot_productclient_broadcast_messages_total`、`iot_productclient_broadcast_resets_total` | counter | 见上文 `iot_<子系统>_broadcast_*` | 产品缓存失效广播（组件 `product-broadcast`，订阅 `dom.product.product.changed`）；`revision` 未变大的消息计为 `ignored` |

#### device 业务指标

由 `services/device/internal/data/metrics*.go` 注册到 `app.Metrics()`。标签没有租户、设备、产品、分组、任务或文件标识，审计和追踪负责关联单次操作。按增量告警的固定标签组合在启动时预置为零，内部拒绝按登记调用方和 `unknown` 与完整方法名的组合预置。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_device_devices_created_total` | counter | `source`（`api`、`batch`、`import`） | 创建的设备数 |
| `iot_device_devices_deleted_total` | counter | `cause`（`user`、`product_deleted`） | 删除的设备数（软删除行的增长，device 设计第 12 节） |
| `iot_device_secret_operations_total` | counter | `op`（`reveal`、`reset`） | 按设备计 |
| `iot_device_status_events_total` | counter | `result`（`applied`、`stale`、`ignored`、`invalid`） | 状态事件处理结果（`invalid` 含租户不一致与字段非法；重复事件计为 `stale`） |
| `iot_device_product_deletions_total` | counter | `result`（`cleaned`、`unverified`、`retry`） | `device-dom-product` 处理结果（`retry` 为核实或清理暂时失败、等待重投，含 product 与 PostgreSQL 不可用；格式非法的事件直接进 DLQ，不计入） |
| `iot_device_product_tombstone_retained_devices_total` | counter | — | 墓碑产品下保留的存量设备数 |
| `iot_device_quota_rejections_total` | counter | `quota` | 配额拒绝 |
| `iot_device_internal_calls_total` | counter | `caller`（登记的服务名或 `unknown`）、`method`、`result`（`allowed`、`denied`） | 内部接口按调用方计数 |
| `iot_device_auth_context_lookups_total` | counter | `result`（`found`、`not_found`） | 认证上下文查询 |
| `iot_device_tasks_total` | counter | `kind`（`import`、`export`）、`result`（`succeeded`、`failed`、`canceled`） | 任务结果 |
| `iot_device_task_duration_seconds` | histogram | `kind` | 任务从开始到结束的耗时 |
| `iot_device_task_file_bytes_total` | counter | `kind`、`file`（`failures`、`result`、`devices`） | 写入 `iot-exports` 的结果文件字节数（导出量与存储增长） |
| `iot_device_query_timeouts_total` | counter | `op`（`list`、`export`、`targets`） | 查询超时 |
| `iot_device_query_rejections_total` | counter | `op`（`list`、`targets`） | 按租户的范围查询并发超出（`RATE_LIMITED`） |
| `iot_device_filter_rejections_total` | counter | `rule` | DSL 被拒（按 device 设计第 5.5.4 节的 rule） |

- `device-status` 在每个 EVENTS 分区各有一个 durable。多个实例上报同一积压量，按 stream 取最大值后再求和。`device-dom-product`、`device-task-import` 与 `device-task-export` 同样按消费者去重。
- `iot_mq_outbox_priority_lag_seconds{svc="device"}` 跟踪吊销优先队列，`outbox.device` 与 `task-cleanup.device` 分别选主。`iot_ratelimit_requests_total` 的 limiter 为 `device_secret` 或 `device_batch`。
- 看板 `iot-device` 使用上表、数据库连接池、iam、`pkg/productclient`、`pkg/oss` 与 gRPC 指标。延迟预算只统计计数、认证上下文和设备身份，详见 [device 设计](../design/device.md) §15。

#### P2 数据面业务指标

P2 数据面服务的业务指标（[P2 数据面共享契约](../design/data-plane.md) §14）。标签不含租户、设备、产品与指令（OBS-11）；`result`、`reason` 的取值清单与预置为零的组合由各服务设计给出。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_connector_connections` | gauge | — | 本节点当前 MQTT 连接数 |
| `iot_connector_connects_total` | counter | `result` | 连接尝试结果（成功、认证失败、限流、接管、UPLINK 不可提交时拒绝准入 `uplink_unavailable` 等） |
| `iot_connector_conn_events_pending` | gauge | — | 本节点待发（尚未收到 PubAck）的 `CONNECT`、`DISCONNECT` 信封数；超过阈值时拒绝新连接准入（P2 数据面共享契约 §5.1） |
| `iot_connector_uplink_commit_duration_seconds` | histogram | — | 上行从收到 PUBLISH 到 UPLINK PubAck（提交点）的耗时，提交时限 5 s（ADR-0020 约定 1） |
| `iot_connector_downlink_results_total` | counter | `result` | 下行投递回执结果（`DeliveryAck` 的结果类别） |
| `iot_connector_reaped_sessions_total` | counter | — | 节点宕机回收者补发 `DISCONNECT(node_down)` 并删除的会话数 |
| `iot_connector_revocation_watermark_regressions_total` | counter | — | 回源的权威结果低于吊销水位、以权威结果纠偏的次数（ADR-0035 约定 4） |
| `iot_connector_downlink_session_mismatch_total` | counter | — | 指令类下行的目标设备与本节点同名会话的设备不一致（设备删除后同名重建）、回执 `NO_SESSION` 的次数 |
| `iot_processor_process_duration_seconds` | histogram | `source`（`uplink` / `script_retry`） | `PUBLISH` 信封从 `receive_time` 到事件全部 PubAck 的耗时（含 UPLINK 排队，与 `MessageTrace.process_latency` 起点相同）；统计范围同 `MessageTrace`，不含 `CONNECT`、`DISCONNECT`、`SUB_LOGOUT` 等连接事件（含回收者补发的 `DISCONNECT`）；从 SCRIPT_RETRY 重新处理的信封按原 `receive_time` 起算、计为 `source="script_retry"`，转存时不记样本；数据面端到端延迟 SLO（P99 < 1 s）的依据，1 s 附近加密桶（OBS-14、OBS-80） |
| `iot_processor_messages_total` | counter | `result` | 上行处理结果（成功、设备报文错误、重复、拒绝等） |
| `iot_processor_dedup_total` | counter | `result` | 去重窗口查询结果（命中、未命中） |
| `iot_processor_dedup_errors_total` | counter | — | Valkey 不可用时跳过去重的次数 |
| `iot_processor_debounce_degraded_total` | counter | `cause`（`scheduler` / `quota` / `product_config` / `session_read`） | 离线防抖降级为立即 OFFLINE 的次数：scheduler 不可用、超时或熔断打开（`scheduler`），登记结果 `QUOTA_EXCEEDED`（`quota`），取不到产品配置（`product_config`），防抖到期复核读会话时 Valkey 出错或 processor 侧 Valkey 熔断打开（`session_read`）；四个取值在注册时预置 0 |
| `iot_processor_product_circuit_open` | gauge | — | processor 侧 product 调用方熔断状态（1 为打开，打开时 `processor-uplink` 与 `processor-script-{pool}` 暂停拉取） |
| `iot_processor_timer_cancel_failures_total` | counter | — | `CONNECT` 尽力取消防抖定时器失败的次数（到期时复核会话，不影响正确性） |
| `iot_processor_script_retry_total` | counter | `pool` | script-runner 平台侧故障时转存 SCRIPT_RETRY 的信封数 |
| `iot_mq_consumer_paused` | gauge | `consumer` | `pkg/mq` 消费者因熔断暂停拉取（1 为暂停）；清单见 [NATS 规范](messaging-nats.md) MQ-72 |
| `iot_command_rtt_seconds` | histogram | — | 指令从下发到收到设备应答的耗时 |
| `iot_command_results_total` | counter | `result` | 指令终态（成功、失败、超时、过期、取消等） |
| `iot_command_queue_length` | gauge | — | 离线队列中待补发的指令数 |
| `iot_command_reply_unmatched_total` | counter | — | 应答或「已送达」事件按（租户, 设备, `command_mid`）找不到指令记录、或目标设备不符而被忽略的次数 |
| `iot_command_status_resend_degraded_total` | counter | — | `command-status` 直接登记补发定时器失败、改写 resend 登记意图的次数 |
| `iot_command_timer_quota_exceeded_total` | counter | — | 定时器登记者收到 `QUOTA_EXCEEDED` 的条目数（该租户的意图被隔离退避） |
| `iot_command_rrpc_timeout_write_failures_total` | counter | — | 同步调用的等待副本超时时写入 TIMEOUT 失败（PG 不可用）的次数，记录交给 rrpc 定时器或终结扫描 |
| `iot_scheduler_timers_pending` | gauge | — | 尚未到期的定时器数 |
| `iot_scheduler_internal_calls_total` | counter | `caller`、`method`、`result` | 内部方法调用结果（含被拒绝）；`ScheduleTimers`、`CancelTimers` 不逐次审计，以此计数与告警代替（SEC-120 例外） |
| `iot_scheduler_fire_delay_seconds` | histogram | — | 到期投递时间与计划到期时间之差；目标 P99 < 1 s（ADR-0040） |
| `iot_script_exec_duration_seconds` | histogram | `pool` | 单次脚本执行耗时 |
| `iot_script_exec_failures_total` | counter | `pool`、`reason` | 执行失败（异常、超时、超出整批预算、输出非法、输出过大） |
| `iot_script_circuit_open_total` | counter | `pool` | 「租户 × 产品 × 脚本版本」熔断打开次数 |
| `iot_push_connections` | gauge | — | 当前 WebSocket / SSE 连接数 |
| `iot_push_dropped_total` | counter | `reason` | 丢弃的推送消息（core 订阅超出待处理上限、慢连接） |

**`pkg/scriptclient` 指标**（调用方侧脚本熔断，子系统为基础组件 `scriptclient`，由使用它的服务在 Registerer 非 nil 时注册到各自的 `app.Metrics()`：processor、command、product（P2）；script-runner 自身不注册）：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_scriptclient_pool_circuit_open` | gauge | `pool` | 按池的调用方熔断状态（1 为打开，P2 数据面共享契约 §8.3） |
| `iot_scriptclient_suspect_total` | counter | `pool` | 把（租户, 产品, 脚本版本）标为疑似的次数（普通批在途时服务端进程退出，P2 数据面共享契约 §8.3） |
| `iot_scriptclient_tenant_circuit_open_total` | counter | `pool` | 调用方侧租户熔断（按租户, 产品, 脚本版本）打开的次数，含半开探测失败后的重新打开 |

- `pkg/tdx` 在 P2 增加语句缓存命中与 prepare 次数指标（`iot_tdx_stmt_cache_total`、`iot_tdx_stmt_prepare_total`），清单见 [TDengine 规范](database-tdengine.md) TD-62。
- 数据面延迟 SLO：上行端到端处理时延（从信封 `receive_time` 起算，含 UPLINK 排队）P99 < 1 s，按 `iot_processor_process_duration_seconds` 计算（OBS-80）；定时器到期时延 P99 < 1 s，按 `iot_scheduler_fire_delay_seconds` 计算。

P2 数据面告警（名称按 OBS-70，阈值与 `for` 由各服务设计按压测结果给出）：

| 告警 | 触发条件 | severity | 所属服务 |
|---|---|---|---|
| `IotDataEventsBufferLow` | EVENTS 有效缓冲时长（`iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"}`）低于 30 分钟（TD-36）；EVENTS 只由本告警负责，`IotMqStreamBufferLow` 排除 EVENTS（规则修改由 T2-17 完成） | `warning` | data |
| `IotDataWriterCircuitOpen` | `data-writer-tdengine` 熔断打开超过 5 分钟 | `warning` | data |
| `IotProcessorUplinkPaused` | `processor-uplink` 因 EVENTS 或 SCRIPT_RETRY 写满或不可用、或 processor 侧 product 熔断打开而暂停拉取；EVENTS 整体故障时同样覆盖 `processor-script-{pool}` 与 `processor-timer` 的暂停（`iot_mq_consumer_paused`） | `warning` | processor |
| `IotProcessorDebounceDegraded` | `iot_processor_debounce_degraded_total{cause!="session_read"}` 增长（scheduler 不可用、超时、熔断打开或超配额，或取不到产品配置，离线防抖降级） | `warning` | processor |
| `IotProcessorTimerSessionDegraded` | `iot_processor_debounce_degraded_total{cause="session_read"}` 增长：防抖到期复核读会话失败（Valkey 出错或 processor 侧 Valkey 熔断打开），直接产出 OFFLINE | `warning` | processor |
| `IotProcessorSchedulerCircuitOpen` | processor 侧的 scheduler 熔断打开（离线防抖直接降级，`CONNECT` 跳过取消） | `warning` | processor |
| `IotProcessorProductCircuitOpen` | processor 侧的 product 熔断打开（`iot_processor_product_circuit_open`），`processor-uplink` 与 `processor-script-{pool}` 暂停拉取 | `warning` | processor |
| `IotCommandResendDegraded` | `iot_command_status_resend_degraded_total` 增长，或定时器登记意图积压（scheduler 不可用时补发与重试等待补登记） | `warning` | command |
| `IotCommandTimerQuotaExceeded` | `iot_command_timer_quota_exceeded_total` 增长：某租户的未结束定时器达到 scheduler 配额，其意图被隔离退避 | `warning` | command |
| `IotSchedulerInternalCallsDenied` | `iot_scheduler_internal_calls_total{result="denied"}` 增长，或调用量相对基线突增（SEC-120 例外的条件） | `warning` | scheduler |
| `IotScriptRunnerUnavailable` | 任一调用方的某个池的调用方熔断打开（`iot_scriptclient_pool_circuit_open == 1`，按 `job`、`pool` 分组），或 `iot_processor_script_retry_total` 持续增长。processor 侧：该池租户的脚本消息转存 SCRIPT_RETRY 等待恢复；command 侧：同步调用返回 `UNAVAILABLE`，异步指令保持 CREATED，由终结扫描重新投递 | `warning` | 调用方（processor、command） |
| `IotProcessorScriptRetryBufferLow` | SCRIPT_RETRY 有效缓冲时长（`iot_mq_stream_buffer_seconds{stream="SCRIPT_RETRY"}`）低于 10 分钟；写满后 `processor-uplink` 暂停拉取，全部租户停顿 | `critical` | processor |
| `IotConnectorRevocationDeadLetter` | `connector-dom-device` 有消息进入 DLQ（ADR-0035） | `critical` | connector |
| `IotConnectorReaperBacklog` | 租约已过期但尚未回收的节点或会话积压 | `warning` | connector |
| `IotConnectorUplinkAdmissionRejected` | `iot_connector_connects_total{result="uplink_unavailable"}` 增长，或 `iot_connector_conn_events_pending` 超过阈值：UPLINK 不可提交，新连接被拒绝准入 | `warning` | connector |
| `IotCommandRrpcTimeoutWriteFailed` | `iot_command_rrpc_timeout_write_failures_total` 增长：同步调用超时写入失败，记录等待定时器或终结扫描置 TIMEOUT | `warning` | command |
| `IotScriptCircuitOpen` | 脚本熔断打开（`iot_script_circuit_open_total` 增长）；调用方侧租户熔断（全部调用方的 `iot_scriptclient_tenant_circuit_open_total`）按退避半开，持续打开超过一个半开周期，或疑似标记（`iot_scriptclient_suspect_total`）持续增长时同样触发；处置为经调用方服务的管理入口手动打开或重置该键的熔断 | `warning` | script-runner（调用方侧条件由 processor、command 的规则覆盖） |
| `IotSchedulerFireDelayHigh` | 定时器到期时延 P99 超过 1 s | `warning` | scheduler |

DLQ 新增的通用告警按 MQ-61 配置。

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
  - 标准库 `http.ServeMux` 在内层请求上记录匹配结果。注册时可用 `mux.Handle("GET /items/{id}", httpx.ServeMuxRoute(handler))` 把 `/items/{id}` 回填到外层追踪、指标与访问日志，保留实际请求方法。参见 [IAM 的 JWKS 注册](../../services/iam/server/http.go)。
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
