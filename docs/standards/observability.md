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

**RED（每个服务的入口）**：由 `pkg/grpcx`（go-grpc-middleware 的标准 gRPC 指标，保留 `grpc_` 原名）、`pkg/httpx`、`pkg/mq` 统一提供，业务代码无需重复实现。按 reason 统计的错误计数为规划项，目前 reason 维度通过边界日志的 `error_reason` 聚合。

| 指标 | 类型 | 标签 |
|---|---|---|
| `grpc_server_started_total`、`grpc_server_handled_total` | counter | `grpc_type`、`grpc_service`、`grpc_method`（handled 另有 `grpc_code`） |
| `grpc_server_handling_seconds` | histogram（带 exemplar） | `grpc_type`、`grpc_service`、`grpc_method` |
| `iot_http_requests_total` | counter | `method`、`route`、`code`（HTTP 状态码），常量标签 `server` |
| `iot_http_request_duration_seconds` | histogram | `method`、`route`（入口使用 `httpx.WithDurationRouteWildcard` 时固定为 `*`，按 RPC 的延迟看后端的 `grpc_server_handling_seconds`；入口可用 `httpx.WithDurationSkipRoutes` 排除耗时由外部设备决定的路由），常量标签 `server` |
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
| 产品与物模型（product） | `iot_product_tsl_publishes_total{result}`、`iot_product_script_publishes_total{result}`、`iot_product_tsl_row_budget_ratio`、`iot_product_internal_calls_total{caller,method,result}`、`iot_productclient_revision_regressions_total`（完整清单见下文「product 业务指标」） |
| 设备与分组（device） | `iot_device_status_events_total{result,state}`、`iot_device_internal_calls_total{caller,method,result}`、`iot_device_tasks_total{kind,result}` 等，完整清单见下文 |
| 证书（pki） | `iot_pki_signer_ready`、`iot_pki_operations_total{method,result}`、`iot_pki_internal_calls_total{caller,method,result}`、`iot_pki_expiring_certificates`、`iot_pki_issuer_expiration_timestamp_seconds`、`iot_pki_root_expiration_timestamp_seconds`、`iot_pki_crl_max_entries`、`iot_pki_expiry_check_timestamp_seconds`。签发能力按副本观察，巡检使用当前 `expiry.pki` 持有者的成功样本 |
| 长任务通知 | `iot_lro_push_errors_total{svc,kind}`。只统计任务状态推送失败，任务最终结果以资源查询为准 |
| 下行投递 | `iot_downlink_dropped_total`。因 NATS 订阅待处理上限而丢弃的条数，无标签，业务拒绝单独计入 connector 下行结果 |

- **OBS-14 必须**：延迟类 histogram 默认使用 `metrics.DurationBuckets`（gRPC、HTTP 标准指标同样使用）；数据面的处理延迟根据 SLO（P99 < 1s）在 1s 附近加密桶；自定义桶在指标的帮助文本中说明。
- **OBS-15 必须**：消费积压指标是扩缩容的依据（KEDA 按 NATS 积压扩缩 processor、data-writer 等），必须准确、及时。

**pkg 提供的认证、缓存与广播指标**（`pkg/mq` 的完整清单见 [消息规范](messaging-nats.md) MQ-72）：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_authn_jwks_fetches_total` | counter | `result`（`success` / `error`） | `authn.RemoteJWKS` 拉取远程 JWKS 的次数（`WithRemoteJWKSMetrics`），两个结果在注册时预置 0 |
| `iot_authn_jwks_last_success_timestamp_seconds` | gauge | — | 最近一次成功拉取的 Unix 时间（秒），从未成功为 0；用于 JWKS 陈旧告警 |
| `iot_<子系统>_broadcast_messages_total` | counter | `subject`、`result`（`applied` / `ignored` / `invalid`） | MQ-19 受控例外广播组件 `pkg/mq/broadcast` 的处理次数；子系统由使用方给出：`iamclient`（`iamclient.Broadcast`，iam 缓存失效广播，push 另含会话吊销与租户停用）、`productclient`（`productclient.Broadcast`，产品缓存失效广播，product T5） |
| `iot_<子系统>_broadcast_resets_total` | counter | `subject`、`reason`（`reconnected` / `slow_consumer`） | 同上组件因 NATS 重连或 slow consumer 可能丢失消息、通知处理器重置的次数，各组合在创建时预置 0 |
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
- 北向 HTTP 指标：`iot_http_requests_total` 与 `iot_http_request_duration_seconds` 的常量标签为 `server="api"`；耗时使用北向专用桶 0.005～5 秒（10 个桶，经 `httpx.WithDurationBuckets`，保留 1 秒桶供延迟 SLI 使用；command 同步等待设备的两条路由不计入耗时）。其他服务同样输出这两个指标，告警与看板按抓取任务附加的 `service="apigw"` 过滤。
- P3 的新增路由超过 200 条。为满足 OBS-12，`iot_http_requests_total` 的 `route` 按后端归并成 `/api/v1/data/*`、`/api/v1/alarm/*`、`/api/v1/notify/*`、`/api/v1/rule/*`，保留真实 `method` 和 `code`。P2 路由及 command 504 预算维持原口径。耗时仍以 `route="*"` 跨路由合并，10 种方法至多 130 条序列。排查单条路由时用日志或追踪中的原模板。
- apigw 依赖的 pkg 指标：`iot_http_*`、`iot_ratelimit_requests_total{limiter="apigw_*"}`（含 AK 回源限额 `apigw_akres`、`apigw_akres_global`）、`iot_authn_jwks_*`、`iot_iamclient_broadcast_*`、`iot_mq_*`（`svc="apigw"`；消费者 `consumer="apigw-dom-token"`、`"apigw-dom-tenant"`）、`iot_cache_pool_*`（`pool="valkey"`、`"valkey-state-writer"`）。gRPC 客户端由 otelgrpc 只生成追踪，没有 Prometheus 指标；iam 后端延迟以 iam 的 `grpc_server_handling_seconds` 观测。

#### product 业务指标

product 的业务指标在 `services/product/internal/data/metrics.go` 集中定义并注册到 `app.Metrics()`，子系统为 `product`，标签有界，不含租户与产品（[product 设计文档](../design/product.md) §15）；按租户定位使用审计与日志。看板 `iot-product.json`、告警 `product.rules.yaml` 只使用本表、下文 `pkg/productclient` 的指标与 pkg 提供的指标。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_product_tsl_publishes_total` | counter | `result`（`published` / `invalid` / `incompatible` / `budget_exceeded` / `warnings_not_acknowledged` / `unchanged` / `conflict` / `quota_exceeded`） | 物模型发布结果 |
| `iot_product_tsl_publish_duration_seconds` | histogram（带 exemplar） | — | 发布事务耗时（含解析与规划），`metrics.DurationBuckets` |
| `iot_product_script_publishes_total` | counter | `result`（`published` / `invalid` / `unchanged` / `conflict` / `quota_exceeded` / `unavailable`） | 解析脚本发布结果，含无法执行发布前检查 |
| `iot_product_tsl_row_budget_ratio` | histogram | — | 发布后累积行长 ÷ 40960；比例桶 0.1～1.0（10 个，OBS-14 自定义桶） |
| `iot_product_tenant_tsl_usage_ratio` | histogram | — | 每次写入草稿或版本后，该租户物模型存储计费字节 ÷ `quota.tsl_bytes_per_tenant`；桶同上 |
| `iot_product_quota_rejections_total` | counter | `quota`（`products_per_tenant` / `tsl_bytes_per_tenant` / `topic_classes_per_product` / `thing_model_versions_per_product` / `script_versions_per_product`） | 配额拒绝次数 |
| `iot_product_internal_calls_total` | counter | `caller`（登记的服务名或 `unknown`）、`method`（完整 gRPC 方法名）、`result`（`allowed` / `denied`） | 服务主体调用内部接口的判定结果（与 iam 同构） |
| `iot_product_signature_verifications_total` | counter | `result`（`valid` / `invalid` / `disabled`） | 动态注册签名校验 |
| `iot_product_secret_operations_total` | counter | `op`（`reveal` / `reset`） | `productSecret` 的查看与重置 |
| `iot_product_key_collisions_total` | counter | — | `productKey` 生成冲突（正常恒为 0） |

- 告警与看板按「增长」判断的固定标签组合在 product 启动时预先输出为 0：`tsl_publishes{result}`、`script_publishes{result}`、`quota_rejections{quota}`、`signature_verifications{result}`、`secret_operations{op}` 的全部取值，以及登记调用方与 `unknown` × `InternalService` 各方法的 `internal_calls{result="denied"}`；`key_collisions` 无标签，注册即为 0。
- product 依赖的 pkg 指标：`grpc_server_*`（服务名为 `iot.product.v1.<Service>`；内部接口为 `iot.product.v1.InternalService`）、`iot_db_*`（`pool="postgres"` 为业务池，`"postgres-dek"` 为 DEKStore 的小连接池）、`iot_mq_*`（含 outbox，`svc="product"`；product 没有 durable consumer）、`iot_authz_*`、`iot_iamclient_broadcast_*`（iam 权限广播）、`iot_leader_*`（`election="outbox.product"`）、`iot_ratelimit_requests_total{limiter=~"product_tsl_(compute|publish)|product_script_(draft|publish)"}`（`ratelimit.Instrument`，按租户、每副本）。

**`pkg/productclient` 指标**（由使用产品缓存的下游服务注册到各自的 `app.Metrics()`：device（P1）、connector、processor、command、data（P2）；product 自身不注册）：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_productclient_revision_regressions_total` | counter | — | 重新回源的结果仍小于回源开始时的已观测 `revision`、以权威结果为准的次数（主库切换、PITR 或伪造的广播，product 设计第 6.3 节）；告警 `IotProductClientRevisionRegression` 按抓取任务 `job` 汇总 |
| `iot_productclient_refreshes_total` | counter | `result`（`success`（含产品已不存在）/ `error`（条目在 TTL 内沿用旧值）） | 重连或 slow consumer 后待复核条目的后台限速刷新；两个结果在注册时预置 0 |
| `iot_productclient_rechecks_total` | counter | `result`（`changed` / `unchanged` / `error`） | 产品配置与版本复核 |
| `iot_productclient_cache_requests_total` | counter | `cache`（`config` / `model` / `compiled`）、`result`（`hit` / `miss`） | 产品配置、原始物模型文档、编译对象各自的访问。编译对象未命中才访问原始文档，命中率按缓存分别计算 |
| `iot_productclient_broadcast_messages_total`、`iot_productclient_broadcast_resets_total` | counter | 见上文 `iot_<子系统>_broadcast_*` | 产品缓存失效广播（组件 `product-broadcast`，订阅 `dom.product.product.changed`）；`revision` 未变大的消息计为 `ignored` |

#### device 业务指标

由 `services/device/internal/data/metrics*.go` 注册到 `app.Metrics()`。标签没有租户、设备、产品、分组、任务或文件标识，审计和追踪负责关联单次操作。按增量告警的固定标签组合在启动时预置为零，内部拒绝按登记调用方和 `unknown` 与完整方法名的组合预置。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_device_devices_created_total` | counter | `source`（`api`、`batch`、`import`） | 创建的设备数 |
| `iot_device_requests_total` | counter | `method`、`code` | 设备请求处理结果，包含限速拒绝 |
| `iot_device_request_replies_total` | counter | `method`、`result`（`sent`、`late`、`failed`） | 要求应答的请求按发送结果计数 |
| `iot_device_request_duration_seconds` | histogram | `method` | 从接入到发出应答的耗时 |
| `iot_device_devices_deleted_total` | counter | `cause`（`user`、`product_deleted`） | 删除的设备数（软删除行的增长，device 设计第 12 节） |
| `iot_device_secret_operations_total` | counter | `op`（`reveal`、`reset`） | 按设备计 |
| `iot_device_status_events_total` | counter | `result`（`applied`、`stale`、`ignored`、`invalid`）、`state`（`online`、`offline`、`sleeping`、`unknown`） | 非法状态事件标为 `invalid`、`unknown`，重复事件计为 `stale`。接管或回收引起的过期离线事件不参与上线告警 |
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
- `iot_mq_outbox_priority_lag_seconds{svc="device"}` 跟踪吊销优先队列，`outbox.device` 与 `task-cleanup.device` 分别选主。`iot_ratelimit_requests_total` 的 limiter 为 `device_secret`、`device_batch` 或 `device_debug`。调试注入使用 `DebugDevice` 的 gRPC 指标与 UPLINK 发布错误，任务推送失败使用 `iot_lro_push_errors_total{svc="device"}`。
- 看板 `iot-device` 使用上表、数据库连接池、iam、`pkg/productclient`、`pkg/oss` 与 gRPC 指标。延迟预算只统计计数、认证上下文和设备身份，详见 [device 设计](../design/device.md) §15。

**`pkg/deviceclient` 指标**由设备认证缓存的使用方注册，组件 `device-broadcast` 订阅 `dom.device.device.changed`。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_deviceclient_evictions_total` | counter | `cache`（`positive` / `negative` / `observed`） | 因容量上限淘汰的条目 |
| `iot_deviceclient_revision_regressions_total` | counter | — | 同一设备重读后仍低于已观测版本的次数 |
| `iot_deviceclient_refreshes_total` | counter | `result`（`success` / `error`） | 待复核认证条目的后台刷新 |
| `iot_deviceclient_rechecks_total` | counter | `result`（`success` / `error`） | 验签失败后实际发起的认证信息复核 |
| `iot_deviceclient_broadcast_messages_total`、`iot_deviceclient_broadcast_resets_total` | counter | 见上文 `iot_<子系统>_broadcast_*` | 设备认证缓存变更广播与重置 |

#### P2 数据面业务指标

P2 数据面服务的业务指标（[P2 数据面共享契约](../design/data-plane.md) §14）。标签不含租户、设备、产品与指令（OBS-11）；`result`、`reason` 的取值清单与预置为零的组合由各服务设计给出。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_connector_connections` | gauge | — | 本节点当前 MQTT 连接数 |
| `iot_connector_connection_limit` | gauge | — | 本节点 `mqtt.max_connections`，按实例计算接入水位 |
| `iot_connector_connects_total` | counter | `result` | 连接尝试结果，`result` 取值见 [connector 设计](../design/connector.md) 第 6.2.3 节（16 个） |
| `iot_connector_messages_received_total` | counter | `protocol` | 收到的上行报文数 |
| `iot_connector_conn_events_pending` | gauge | — | 本节点待发（尚未收到 PubAck）的 `CONNECT`、`DISCONNECT` 信封数；超过阈值时拒绝新连接准入（P2 数据面共享契约 §5.1） |
| `iot_connector_uplink_commit_duration_seconds` | histogram | — | 取得在途名额后至提交结果确定，含重试。正常提交时限 5 s（ADR-0020 约定 1） |
| `iot_connector_uplink_byte_wait_duration_seconds` | histogram | — | QoS1/2 读正文前等待分区字节额度的时间，含取消 |
| `iot_connector_uplink_reserved_bytes` | gauge | — | 本节点已预留的 QoS1/2 PUBLISH 剩余长度之和 |
| `iot_connector_will_reserved_bytes` | gauge | — | 本节点保留的遗嘱主题、正文及属性键值字节数 |
| `iot_connector_downlink_reserved_bytes` | gauge | — | 下行写队列、写入中和待确认的计费字节，广播正文只计一次 |
| `iot_connector_downlink_budget_rejections_total` | counter | — | 本节点下行额度不足导致的投递拒绝次数 |
| `iot_connector_uplink_admission_duration_seconds` | histogram | — | 进入常规提交路径后等待连接、分区和节点名额的时间，含遗嘱和送达回执 |
| `iot_connector_uplink_ack_duration_seconds` | histogram | — | PUBLISH 固定头读完到 PUBACK 或 PUBREC 写出，含否定确认与重复 PUBREC，未写出不计 |
| `iot_connector_downlink_results_total` | counter | `result` | 下行投递回执结果（`DeliveryAck` 的结果类别） |
| `iot_connector_reaped_sessions_total` | counter | — | 节点宕机回收者补发 `DISCONNECT(node_down)` 并删除的会话数 |
| `iot_connector_revocation_watermark_regressions_total` | counter | — | 回源的权威结果低于吊销水位、以权威结果纠偏的次数（ADR-0035 约定 4） |
| `iot_connector_downlink_session_mismatch_total` | counter | — | 指令类下行的目标设备与本节点同名会话的设备不一致（设备删除后同名重建）、回执 `NO_SESSION` 的次数 |
| `iot_connector_connect_duration_seconds` | histogram | — | 收到 CONNECT 到写出 CONNACK 的耗时 |
| `iot_connector_disconnects_total` | counter | `reason`（设备协议 §11.7） | 断开次数 |
| `iot_connector_uplink_results_total` | counter | `qos`、`result`（`committed` / `unavailable` / `rate_limited` / `denied` / `malformed` / `superseded` / `unsupported` / `invalid`） | 上行处理结果（connector 设计第 6.7.3 节） |
| `iot_connector_subscribe_rejections_total` | counter | `reason`（`acl_denied` / `shared_subscription` / `subscription_limit`） | 被拒绝的订阅 filter 数 |
| `iot_connector_uplink_inflight` | gauge | — | 上行在途名额的占用数（已异步发布、尚未收到 PubAck） |
| `iot_connector_uplink_partition_stalled` | gauge | `partition` | UPLINK 分区停顿状态，1 为持续 5 s 没有提交成功 |
| `iot_connector_broadcast_skipped_total` | counter | — | 广播因下行在途已满、报文过大等原因跳过的连接数 |
| `iot_connector_kicks_total` | counter | `action`、`result`（`done` / `not_found` / `rejected` / `no_responder` / `timeout`） | 节点控制请求结果（发起方） |
| `iot_connector_reconcile_sessions_total` | counter | `result`（`restored` / `superseded` / `revoked` / `error`） | 对账中与注册表不一致的会话 |
| `iot_connector_reconcile_duration_seconds` | histogram | `result`（`ok` / `partial` / `skipped`） | 每轮对账的 Valkey 读取累计耗时 |
| `iot_connector_reconcile_age_seconds` | gauge | — | 距上次完整成功一轮对账的时间 |
| `iot_connector_rechecks_total` | counter | `kind`（`device` / `certificate`）、`result`（`unchanged` / `revoked` / `unavailable`） | 在线会话主动复核 |
| `iot_connector_expired_nodes` | gauge | — | 租约已过期且未回收完的节点数，由回收者的领导者上报 |
| `iot_connector_lease_age_seconds` | gauge | — | 距上次节点租约续约成功的时间 |
| `iot_connector_tenant_sync_age_seconds` | gauge | — | 距上次租户状态全量对账成功的时间 |
| `iot_connector_tenant_state_events_total` | counter | `result`（`applied` / `stale` / `rejected_jump`） | 租户状态事件的合并结果；`rejected_jump` 为超过版本跳变上限 |
| `iot_connector_crl_age_seconds` | gauge | — | 使用中的签发者里，距上次成功拉取 CRL 最久的时间；没有使用中的签发者时不输出 |
| `iot_connector_crl_regressed_issuers` | gauge | — | CRL 编号倒退、正在拒绝新连接的签发者数 |
| `iot_connector_config_reloads_total` | counter | `kind`（`tls` / `blocklist`）、`result` | 热更新结果 |
| `iot_connector_trace_publish_failures_total` | counter | — | 连接日志发布失败次数 |
| `iot_processor_process_duration_seconds` | histogram | `source`（`uplink` / `script_retry` / `telemetry`） | `PUBLISH` 信封从 `receive_time` 到事件全部 PubAck 的耗时（含 UPLINK 排队，与 `MessageTrace.process_latency` 起点相同）；统计全部 `PUBLISH` 信封，与是否产生 `MessageTrace` 无关，不含 `CONNECT`、`DISCONNECT`、`SUB_LOGOUT` 等连接事件（含回收者补发的 `DISCONNECT`）；从 SCRIPT_RETRY 重新处理的信封按原 `receive_time` 起算、计为 `source="script_retry"`；遥测日志的上报计为 `source="telemetry"`，以写入标准化日志代替事件 PubAck；样本在事件全部 PubAck 时记一次：在此之前转存的不记，应答编码阶段转存的在首次处理时已记；`receive_time` 晚于本机时钟时记 0；数据面端到端延迟 SLO（P99 < 1 s）的依据，1 s 附近加密桶（OBS-14、OBS-80） |
| `iot_processor_messages_total` | counter | `result`（`ok` / `device_error` / `unsupported` / `duplicate` / `script_error` / `forbidden` / `deferred` / `retry` / `hold` / `invalid`） | 每条上行信封每处理一次计一次；`deferred` 为转存 SCRIPT_RETRY，`hold` 为熔断期间留在本地 |
| `iot_processor_dedup_total` | counter | `result`（`hit` / `miss`） | 去重窗口查询结果 |
| `iot_processor_dedup_errors_total` | counter | — | Valkey 不可用时跳过去重的次数 |
| `iot_processor_debounce_degraded_total` | counter | `cause`（`scheduler` / `quota` / `product_config` / `session_read`） | 离线防抖降级为立即 OFFLINE 的次数：scheduler 不可用、超时或熔断打开（`scheduler`），登记结果 `QUOTA_EXCEEDED`（`quota`），取不到产品配置（`product_config`），防抖到期复核读会话时 Valkey 出错或 processor 侧 Valkey 熔断打开（`session_read`）；四个取值在注册时预置 0 |
| `iot_processor_product_circuit_open` | gauge | — | processor 侧 product 调用方熔断状态（1 为打开，打开时 `processor-uplink` 与 `processor-script-{pool}` 暂停拉取） |
| `iot_processor_timer_cancel_failures_total` | counter | — | `CONNECT` 尽力取消防抖定时器失败的次数（到期时复核会话，不影响正确性） |
| `iot_processor_script_retry_total` | counter | `pool`、`reason`（`platform` / `tenant_overload`） | 转存 SCRIPT_RETRY 的信封数：`platform` 为 script-runner 平台侧故障或池的执行能力不足，`tenant_overload` 为租户超出脚本名额 |
| `iot_processor_script_overload_rejected_total` | counter | `pool` | 租户过载且超出转存上限，按 6801 处理的信封数 |
| `iot_processor_points_total` | counter | `kind`（`property` / `event`）、`result`（`accepted` / `dropped`） | 数据点计量 |
| `iot_processor_batch_stage_duration_seconds` | histogram | `stage`（`resolve` / `script` / `dedup` / `recheck` / `publish` / `record` / `encode` / `defer` / `receipt` / `decide`） | 批处理各阶段耗时，`defer` 为转存 SCRIPT_RETRY，`receipt` 为处理凭证发布，`decide` 为遥测日志整批计算 |
| `iot_processor_debounce_total` | counter | `result`（`scheduled` / `superseded` / `offline` / `reconnected`） | 离线防抖登记与到期判定的正常结果，降级另计 |
| `iot_processor_circuit_open` | gauge | `dependency`（`events` / `script_retry` / `scheduler` / `valkey`） | processor 侧熔断状态（1 为打开）；product 见 `iot_processor_product_circuit_open` |
| `iot_processor_best_effort_failures_total` | counter | `target`（`trace` / `realtime` / `reply`） | 至多一次发布（TRACE、`rt`、系统应答）的失败 |
| `iot_processor_script_overrides` | gauge | — | 控制表中的脚本熔断人工打开记录数，含脚本版本已更新、不再起作用的记录 |
| `iot_processor_script_override_sync_failures_total` | counter | — | 读取脚本熔断控制表失败的次数 |
| `iot_processor_audit_result_failures_total` | counter | — | 脚本熔断人工干预执行后的审计没有写入的次数（ADR-0043） |
| `iot_data_writer_messages_total` | counter | `consumer`、`result`（`written` / `skipped` / `expired` / `invalid` / `retry` / `held`） | writer 逐条处理结果 |
| `iot_data_writer_unproven_failures_total` | counter | `type`（`log` / `job` / `ota` / `req`） | 不参与来源证明的设备事件永久失败 |
| `iot_data_writer_points_expired_total` | counter | `consumer` | 接收时已越过保留界限的点，按投递统计 |
| `iot_data_writer_batch_duration_seconds` | histogram | `consumer` | 单批处理耗时 |
| `iot_data_writer_end_to_end_seconds` | histogram | `consumer` | 事件发布到写入成功的耗时 |
| `iot_data_tdengine_circuit_state` | gauge | — | writer 的 TDengine 熔断：0 关闭、1 恢复中、2 打开 |
| `iot_data_valkey_circuit_open` | gauge | — | `data-writer-latest` 的 Valkey 熔断（1 为打开） |
| `iot_data_product_circuit_open` | gauge | — | writer 的 product 熔断（1 为打开，`data-writer-tdengine` 暂停） |
| `iot_data_schema_request_circuit_open` | gauge | — | 写入补偿通道熔断（1 为打开，`data-writer-tdengine` 暂停） |
| `iot_data_query_circuit_open` | gauge | — | data-api 的 TDengine 查询熔断（1 为打开） |
| `iot_data_schema_requests_total` | counter | `source`（`tsl_published` / `write_compensation` / `startup`）、`result` | DDL 处理结果含 `succeeded`、`pending`，以及 `PRODUCT_NOT_FOUND`、`DATABASE_MISSING`、`SCHEMA_CONFLICT`、`ROW_BUDGET_EXCEEDED` 四种失败 |
| `iot_data_schema_request_age_seconds` | gauge | — | 最久未处理的 schema 请求的等待时长 |
| `iot_data_schema_drifts` | gauge | `kind`（`stable` / `column` / `tag` / `width`） | 结构核对发现、尚未处置的差异数（ADR-0046 约定 5），只由 schema leader 输出 |
| `iot_data_schema_check_timestamp_seconds` | gauge | — | 最近一次核对完全部库的时间，只由 schema leader 输出 |
| `iot_data_schema_cache_refreshes_total` | counter | `trigger` | 存储 schema 缓存回源 |
| `iot_data_route_refreshes_total` | counter | `trigger`、`result` | 租户档位路由对账 |
| `iot_data_route_unknown_tenant_total` | counter | — | 对账后仍没有档位库的消息数 |
| `iot_data_latest_backfills_total` | counter | `result` | 最新值回填结果，含放弃的原因 |
| `iot_data_latest_backfill_queue_length` | gauge | — | 回填队列长度 |
| `iot_data_queries_total` | counter | `query`、`result`（含 `fallback` / `incomplete` / `rejected` / `timeout`） | data-api 查询结果 |
| `iot_data_query_duration_seconds` | histogram | `query` | data-api 查询耗时 |
| `iot_data_queries_abandoned` | gauge | — | 已返回超时、仍在驱动中执行的查询数 |
| `iot_data_dlq_operations_total` | counter | `operation`（`view` / `replay` / `discard` / `delete`）、`result`（`succeeded` / `duplicate` / `failed`） | 死信查看、重放和丢弃，批量重放按条计入。重放成功后删除残留记录失败额外计为 `delete` / `failed` |
| `iot_data_reader_adapter_writes_total` | counter | `operation`（`insert` / `stmt`） | 专用读端适配器 CSV 中的写入尝试，由 Collector 脱敏后按日志条数统计。无新事件一分钟后序列过期，以十分钟窗口内出现正值触发告警 |
| `iot_data_dlq_replay_published_total` | counter | `consumer`（各脚本池的 `processor-script-{pool}` 合计为 `processor-script`） | 预期由该消费者收到的重放消息数，发布前累加，启动时按重放登记表预置 0；重放上行死信时另给 `processor-script` 加 1 |
| `iot_mq_consumer_paused` | gauge | `consumer` | `pkg/mq` 消费者因熔断暂停拉取（1 为暂停）；清单见 [NATS 规范](messaging-nats.md) MQ-72 |
| `iot_command_rtt_seconds` | histogram | — | 指令从下发到收到设备应答的耗时 |
| `iot_command_results_total` | counter | `result`（`succeeded` / `reply_failed` / `failed` / `timeout` / `expired` / `canceled`） | 指令终态；`reply_failed` 为设备应答码不是 200，`failed` 为平台侧失败 |
| `iot_command_queue_length` | gauge | — | 离线队列中待补发的指令数（按 PG 中排队状态的指令统计，由 `cq-rebuild.command` 的 leader 每分钟更新） |
| `iot_command_reply_unmatched_total` | counter | — | 应答或「已送达」事件按（租户, 设备, `command_mid`）找不到指令记录、或目标设备不符而被忽略的次数 |
| `iot_command_status_resend_degraded_total` | counter | — | `command-status` 直接登记补发定时器失败、改写 resend 登记意图的次数 |
| `iot_command_timer_quota_exceeded_total` | counter | — | 定时器登记者收到 `QUOTA_EXCEEDED` 的条目数（该租户的意图被隔离退避） |
| `iot_command_rrpc_timeout_write_failures_total` | counter | — | 同步调用的等待副本超时时写入 TIMEOUT 失败（PG 不可用）的次数，记录交给 rrpc 定时器或终结扫描 |
| `iot_command_dispatch_total` | counter | `trigger`（`request` / `resend` / `retry` / `sweep`）、`result`（`written` / `not_subscribed` / `rate_limited` / `transient_error` / `no_session` / `node_draining` / `expired` / `rejected` / `unknown` / `superseded` / `script_error` / `script_rejected` / `payload_too_large` / `script_unavailable` / `session_error`） | 每次下发的结果，各取值对应 [command 设计](../design/command.md) 第 5.5 节结果处理表的一行 |
| `iot_command_dispatch_duration_seconds` | histogram | — | 从收到请求到写出设备连接的耗时；只在请求路径写出时记录，不含离线补发、重试与重新投递 |
| `iot_command_failures_total` | counter | `reason`（`DEVICE_OFFLINE` / `DEVICE_NOT_SUBSCRIBED` / `RATE_LIMITED` / `UNAVAILABLE` / `COMMAND_DELIVERY_REJECTED` / `COMMAND_DELIVERY_UNKNOWN` / `COMMAND_SUPERSEDED` / `COMMAND_SCRIPT_FAILED` / `COMMAND_PAYLOAD_TOO_LARGE` / `COMMAND_QUEUE_FULL` / `COMMAND_QUEUE_EVICTED` / `COMMAND_ATTEMPTS_EXHAUSTED`） | 平台侧失败，取值为指令记录的 `error_reason`；全部取值预置 0 |
| `iot_command_overdue` | gauge | — | 超过截止时间 90 秒仍未终结的指令数；更新者同 `iot_command_queue_length`，没有持有租约或统计失败时不输出 |
| `iot_command_sync_inflight` | gauge | — | 本副本等待中的同步调用数 |
| `iot_command_timer_intents` | gauge | `state`（`pending` / `quarantined`） | 定时器登记意图数 |
| `iot_command_timer_intent_lag_seconds` | gauge | `kind`（`rrpc` / `resend` / `retry` / `expire`） | 该种类最早一条待处理意图的等待时长，没有时为 0 |
| `iot_command_queue_rebuilds_total` | counter | `cause`（`marker_missing` / `periodic`）、`result`（`success` / `error`） | 离线队列重建与核对的轮次；全部组合预置 0 |
| `iot_command_queue_markers_not_ready` | gauge | — | 不是 `ready` 的离线队列代标记数，由 leader 每次检查后更新 |
| `iot_command_queue_repaired_total` | counter | `kind`（`member` / `trigger`） | 核对时补齐的队列成员数，以及为缺少触发点的指令补登记的重试数 |
| `iot_command_broadcasts_total` | counter | `result`（`complete` / `partial` / `unknown`） | 广播次数；`partial` 为有节点没有返回 WRITTEN（没有回执，或拒绝执行） |
| `iot_command_publish_failures_total` | counter | `target`（`rt` / `rpc_reply`） | 尽力发布的 core 消息失败次数；两个取值预置 0 |
| `iot_scheduler_timers_pending` | gauge | — | 本副本持有的分片中尚未到期的定时器数，按实例求和得到总数 |
| `iot_scheduler_internal_calls_total` | counter | `caller`、`method`、`result`（`allowed` / `denied`） | 内部方法的调用判定，`denied` 预置 0；`ScheduleTimers`、`CancelTimers` 不逐次审计，以此计数与告警代替（SEC-120 例外） |
| `iot_scheduler_timer_operations_total` | counter | `caller`、`outcome`（`created` / `replaced` / `unchanged` / `superseded` / `quota_exceeded` / `canceled` / `not_found` / `kept_newer`） | 登记与取消的逐条结果 |
| `iot_scheduler_fire_delay_seconds` | histogram | — | 到期时延：收到 PubAck 的时间减去应投递时刻，即 max(计划到期时间, 登记时间)；目标 P99 < 1 s（ADR-0040） |
| `iot_scheduler_dispatch_lag_seconds` | gauge | — | 投递滞后：现在减去投递水位，取本副本持有的分片中的最大值。水位之前应投递的定时器都已投递，取得租约时为当时的时刻；正常时约 1 秒，扫描或发布停顿时持续增长（[scheduler 设计](../design/scheduler.md) 第 15 节） |
| `iot_scheduler_fires_total` | counter | `result`（`published` / `duplicate` / `failed` / `stale`） | 投递循环的发布结果；`duplicate` 为命中 TIMERS 去重窗口，`stale` 为发布后发现已被取消或覆盖。经 outbox 补投递的见 `iot_mq_outbox_*` |
| `iot_scheduler_index_degraded` | gauge | — | 近端索引不可用、改为每 200 ms 扫描 PG 时为 1 |
| `iot_scheduler_index_errors_total` | counter | `operation`（`add` / `due` / `trim` / `members`） | 近端索引操作错误 |
| `iot_scheduler_purge_lag_seconds` | gauge | — | 最早一个超过 24 小时保留期而未删除的行已超期的时间 |
| `iot_script_exec_duration_seconds` | histogram | `pool` | 已发布脚本的单条执行耗时（执行子进程内测得，不含排队与编译）；自定义桶 0.1～250 ms |
| `iot_script_exec_failures_total` | counter | `pool`、`reason`（`exception` / `timeout` / `memory` / `crash` / `output_invalid` / `output_too_large` / `batch_output` / `batch_budget`） | 逐条失败：脚本异常、超时、内存超限、执行子进程异常退出、输出非法、单条输出过大、超出整批输出上限、脚本耗时用完整批预算未执行 |
| `iot_script_circuit_open_total` | counter | `pool` | 「租户 × 产品 × 脚本版本」服务端熔断打开次数，含探测失败后的重新打开 |
| `iot_script_rejections_total` | counter | `pool`、`reason`（`circuit_open` / `compile_failed` / `tenant_busy` / `overloaded`） | 没有逐条结果的整批错误，不含回源失败；`overloaded` 为其余全部 `UNAVAILABLE`：副本准入、等待槽位到期、CPU 争用用完预算、执行子进程不能启动 |
| `iot_script_queue_wait_seconds` | histogram | `pool` | 从取得源码到取得执行槽位的等待 |
| `iot_script_worker_busy`、`iot_script_worker_slots` | gauge | `pool` | 执行中的子进程数与配置的槽位数 |
| `iot_script_worker_exits_total` | counter | `pool`、`reason`（`timeout` / `memory` / `crash` / `recycle`） | 执行子进程退出，含编译阶段与草稿 |
| `iot_script_worker_start_failures_total` | counter | `pool` | 执行子进程启动失败，含 READY 超时与版本不符 |
| `iot_script_source_loads_total` | counter | `pool`、`result`（`hit` / `loaded` / `not_found` / `mismatch` / `error`） | 脚本源码缓存查询与回源结果；`mismatch` 为版本或摘要不符 |
| `iot_script_draft_runs_total` | counter | `pool`、`result`（`ok` / `failed` / `compile_error` / `rejected`） | 草稿运行结果，不计入 `iot_script_exec_failures_total` |
| `iot_script_internal_calls_total` | counter | `caller`、`method`、`result`（`allowed` / `denied`） | 内部方法按调用方计数 |
| `iot_push_connections` | gauge | `transport`（`websocket` / `sse`） | 当前实时连接数 |
| `iot_push_connection_limit`、`iot_push_device_subscription_limit` | gauge | — | 单副本连接数、设备订阅数上限 |
| `iot_push_sessions` | gauge | `state`（`pending` / `active` / `suspended` / `reauthentication_required`） | 会话状态分布 |
| `iot_push_handshakes_total` | counter | `transport`、`result`（`ok` / `unauthenticated` / `denied` / `quota` / `rate_limited` / `invalid` / `unavailable` / `internal`） | 从接受请求到首次认证结束的结果，每个连接一次；最后一次提交得到 `UNAVAILABLE`、之后没有成功的连接计为 `unavailable`；租户已停用计为 `denied` |
| `iot_push_handshake_duration_seconds` | histogram | `transport` | 收到令牌到会话可用的耗时 |
| `iot_push_closes_total` | counter | `reason`（`client` / `token_expired` / `reauthentication_timeout` / `session_mismatch` / `session_revoked` / `tenant_disabled` / `slow_consumer` / `heartbeat` / `protocol` / `quota` / `shutdown` / `internal`） | 首次认证成功之后的连接关闭原因 |
| `iot_push_messages_total` | counter | `type`、`result`（`matched` / `unmatched` / `invalid` / `unregistered`） | 收到的 `rt` 消息 |
| `iot_push_frames_total` | counter | `type` | 写出的更新帧 |
| `iot_push_dropped_total` | counter | `reason`（`upstream` / `queue_overflow` / `tenant_memory` / `replica_memory`） | 丢弃的更新：core 订阅超出待处理上限、会话发送队列溢出、租户与副本的排队字节达到上限 |
| `iot_push_data_loss_notices_total` | counter | `cause` | 发给客户端的「更新可能丢失」通知 |
| `iot_push_delivery_duration_seconds` | histogram（带 exemplar） | `type` | 从收到 `rt` 消息到写入客户端连接完成，不含会话暂停期间；0.2 s 附近加密桶（OBS-14） |
| `iot_push_event_age_seconds` | histogram | `type`（不含 `status`） | 分发时刻减去平台时间（属性取 `receive_time`，指令与任务取状态变化时间） |
| `iot_push_queued_bytes` | gauge | — | 全部发送队列与控制队列（待发的更新与应答）的字节数 |
| `iot_push_device_subscriptions`、`iot_push_tenant_subscriptions` | gauge | — | 设备订阅对数（含不可见的设备）、NATS 租户订阅数 |
| `iot_push_visibility_resolves_total` | counter | `trigger`（`subscribe` / `periodic` / `permission` / `renewal`）、`result`（`ok` / `rate_limited` / `unavailable` / `error`） | `ResolveDeviceTargets` 调用 |
| `iot_push_visibility_resolve_duration_seconds` | histogram | — | 单次可见性解析耗时 |
| `iot_push_revocation_lag_seconds` | histogram | — | 会话吊销、租户停用与用户授权变化的生效延迟（本副本处理完全部匹配会话的时刻 − `occur_time`，ADR-0045）；桶同 `iot_apigw_revocation_lag_seconds`，目标 P99 ≤ 5 秒 |
| `iot_push_revocation_records` | gauge | — | 内存中保留的吊销记录数 |
| `iot_push_revocation_evictions_total` | counter | — | 达到 `revocation.max_records` 而提前淘汰的吊销记录，相应令牌最晚在到期时失效 |

**simulator 指标**（测试工具，只在压测与 e2e 环境抓取；`group` 为场景分组名，每个场景不超过 16 个；取值清单见 [device-sdk 设计](../design/device-sdk.md) 第 15.1 节）：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_simulator_connections` | gauge | `group` | 当前在线设备数 |
| `iot_simulator_connects_total` | counter | `group`、`result` | 连接尝试 |
| `iot_simulator_disconnects_total` | counter | `group`、`by` | 断开，按发起方 |
| `iot_simulator_uplink_messages_total` | counter | `group`、`kind`、`result` | 上行最终结果 |
| `iot_simulator_uplink_resends_total` | counter | `cause` | 应用层重发 |
| `iot_simulator_uplink_commit_duration_seconds` | histogram | `group` | 写出到 PUBACK |
| `iot_simulator_uplink_reply_duration_seconds` | histogram | `group` | 写出到平台应答，1 s 附近加密桶（OBS-14） |
| `iot_simulator_schedule_lag_seconds` | histogram | — | 压测端调度延迟；计量阶段 P99 超过 100 ms 时本次运行无效 |
| `iot_simulator_outbox_messages` | gauge | `group` | 全部设备待发报文合计 |
| `iot_simulator_downlink_messages_total` | counter | `group`、`result` | 收到的下行 |
| `iot_simulator_commands_total` | counter | `kind`、`result` | 经北向 API 下发的指令 |

**`pkg/scriptclient` 指标**（调用方侧脚本熔断，子系统为基础组件 `scriptclient`，由使用它的服务在 Registerer 非 nil 时注册到各自的 `app.Metrics()`：processor、command、product（P2）；script-runner 自身不注册）：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_scriptclient_pool_circuit_open` | gauge | `pool` | 按池的调用方熔断状态（1 为打开，P2 数据面共享契约 §8.3） |
| `iot_scriptclient_suspect_total` | counter | `pool` | 把（租户, 产品, 脚本版本）标为疑似的次数（普通批在途时服务端进程退出，P2 数据面共享契约 §8.3） |
| `iot_scriptclient_tenant_circuit_open_total` | counter | `pool` | 调用方侧租户熔断（按租户, 产品, 脚本版本）打开的次数，含半开探测失败后的重新打开 |

- `pkg/tdx` 在 P2 增加语句缓存命中与 prepare 次数指标（`iot_tdx_stmt_cache_total`、`iot_tdx_stmt_prepare_total`），清单见 [TDengine 规范](database-tdengine.md) TD-62。
- 数据面延迟 SLO：上行端到端处理时延（从信封 `receive_time` 起算，含 UPLINK 排队）P99 < 1 s，按 `iot_processor_process_duration_seconds` 计算（OBS-80）；定时器到期时延 P99 < 1 s，按 `iot_scheduler_fire_delay_seconds` 计算。
- data 的 30 天 SLO 见 `deploy/observability/slo/data.yaml`。北向查询非 5xx 比例为 99.9%。最新值查询在 100 ms 内完成的占 99%，原始属性、设备日志、任务尝试与 OTA 流水查询合计在 500 ms 内完成的占 99%，聚合查询在 2 s 内完成的占 99%，事件发布到落库在 1 s 内完成的占 99%。
- push 的 SLO（`deploy/observability/slo/push.yaml`，30 天）：握手可用性 99.9%（`iot_push_handshakes_total` 中 `result` 不为 `unavailable`、`internal`）；投递时延 99% ≤ 0.2 s（`iot_push_delivery_duration_seconds`）。SSE 请求的 `iot_http_request_duration_seconds{server="realtime"}` 是流的存续时间，不用于延迟告警与 SLO。
- 其余数据面服务的 SLO 见各自设计文档的「监控告警」一节。

P2 数据面告警（名称按 OBS-70；`for` 与处置见各服务设计的「监控告警」一节，阈值由 P2 压测校准）。带 `team: security` 的告警不论级别都送安全值班：

| 告警 | 触发条件 | severity | 所属服务 |
|---|---|---|---|
| `IotMqDataPlaneBufferLow` | UPLINK 有效缓冲低于 15 分钟，或 TIMERS、TRACE 低于 10 分钟，持续 2 分钟 | `warning` | mq |
| `IotDeviceStatusStaleSpike` | 10 分钟内过期或重复的 ONLINE 超过 100 条且超过全部 ONLINE 的 10%，检查重投与 epoch 回退 | `warning` | device |
| `IotProductScriptCheckUnavailable` | `iot_product_script_publishes_total{result="unavailable"}` 在 10 分钟内增长，持续 10 分钟 | `warning` | product |
| `IotIamAccessKeyResolveBurst` | 10 分钟内找到和未找到的访问密钥解析总量超过 6000 次且超过此前 1 小时折算基线 10 倍 | `info`，`team: security` | iam |
| `IotDataEventsBufferLow` | EVENTS 有效缓冲时长（`iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"}`）低于 30 分钟（TD-36）；EVENTS 只由本告警负责，`IotMqStreamBufferLow` 排除 EVENTS | `warning` | data |
| `IotDataWriterCircuitOpen` | TDengine 熔断未关闭（打开或恢复中）超过 5 分钟：`min_over_time(iot_data_tdengine_circuit_state[5m]) > 0`；磁盘空间不足时熔断在两个状态之间往复，只看「打开」会漏报 | `warning` | data |
| `IotDataWriterDependencyCircuitOpen` | `iot_data_product_circuit_open` 或 `iot_data_schema_request_circuit_open` 为 1 超过 5 分钟，`data-writer-tdengine` 已暂停 | `warning` | data |
| `IotDataWriterLagHigh` | `data-writer-tdengine` 未暂停而积压超过 10 万条持续 5 分钟 | `warning` | data |
| `IotDataWriterDlq` | data 的任一 durable 新增死信 | `warning` | data |
| `IotDataTslDeadLetter` | `data-dom-tsl` 有消息进入 DLQ | `critical` | data |
| `IotDataSchemaRequestStuck` | TDengine 熔断关闭而 schema 请求等待超过 60 s | `critical` | data |
| `IotDataSchemaConflict` | schema 请求失败（产品不存在、库不存在、结构冲突、超过行长或列数预算） | `warning` | data |
| `IotDataRouteUnknownTenant` | 对账后仍有租户没有档位库，持续 5 分钟 | `critical` | data |
| `IotDataWriteErrors` | 排除过期数据，批次错误占写入批次或非法行占已写加非法行的比例超过 1%，持续 5 分钟（TD-62、TD-63） | `critical` | data |
| `IotDataWriteLatencyHigh` | `iot_tdx_write_duration_seconds` P99 超过 1 s 持续 5 分钟（TD-63） | `warning` | data |
| `IotDataLatestCircuitOpen` | `data-writer-latest` 的 Valkey 熔断打开超过 2 分钟 | `critical` | data |
| `IotDataQueryAvailabilityBudgetBurn`、`IotDataQueryLatencyHigh`、`IotDataWriteLatencyBudgetBurn` | 查询可用性、三项查询时延、写入时延 SLO 的多窗口燃烧率（data 设计第 15.2、15.3 节） | `critical` / `warning` | data |
| `IotDataDlqReplayed` | 发生死信重放 | `info`，`team: security` | data |
| `IotDataReplayUnaccounted` | 某消费者 15 分钟内收到的重放消息多于 data-api 25 小时内的发布记录（各脚本池合并比较；表达式与聚合规则 `consumer:iot_mq_replayed_messages:increase15m` 见 [data 设计](../design/data.md) 第 15.2 节） | `critical`，`team: security` | data |
| `IotDataReaderAdapterWrite` | data-api 专用 taosAdapter 出现 INSERT 或 STMT 记录（ADR-0046） | `critical`，`team: security` | data |
| `IotDataSchemaDrift` | TDengine 中出现平台没有创建的超级表、列、标签，或被加宽的字符串列（`iot_data_schema_drifts` > 0，ADR-0046） | `critical`，`team: security` | data |
| `IotDataSchemaCheckStale` | 超过 3 小时没有完成一次结构核对，或该指标缺失 10 分钟 | `warning` | data |
| `IotInfraTdengineDnodeDown` | `taos_cluster_info_dnodes_alive` 小于 `taos_cluster_info_dnodes_total` 持续 2 分钟（TD-63） | `critical` | infra |
| `IotInfraTdengineDiskHigh` | dnode 磁盘使用率超过 80% 持续 10 分钟（TD-63） | `warning` | infra |
| `IotInfraTdengineSubtablesSurge` | 子表当前总数超过 1 万张且比 24 小时前增长超过 20%（TD-63） | `warning` | infra |
| [IotInfraTempoLiveTracesExceeded](../ops/runbooks/infra/iot-infra-tempo-live-traces-exceeded.md) | 最近 5 分钟观测到 `tempo_discarded_spans_total{reason="live_traces_exceeded"}` 增量。告警汇总丢弃量，看板另取 `tempo_ingester_live_traces` 最大值，两者均不保留租户标签 | `warning` | infra |
| `IotProcessorUplinkPaused` | `processor-uplink` 因 EVENTS 或 SCRIPT_RETRY 写满或不可用、或 processor 侧 product 熔断打开而暂停拉取；EVENTS 整体故障时同样覆盖 `processor-script-{pool}` 与 `processor-timer` 的暂停（`iot_mq_consumer_paused`） | `warning` | processor |
| `IotProcessorDebounceDegraded` | `iot_processor_debounce_degraded_total{cause!="session_read"}` 增长（scheduler 不可用、超时、熔断打开或超配额，或取不到产品配置，离线防抖降级） | `warning` | processor |
| `IotProcessorTimerSessionDegraded` | `iot_processor_debounce_degraded_total{cause="session_read"}` 增长：防抖到期复核读会话失败（Valkey 出错或 processor 侧 Valkey 熔断打开），直接产出 OFFLINE | `warning` | processor |
| `IotProcessorSchedulerCircuitOpen` | `iot_processor_circuit_open{dependency="scheduler"} == 1`（离线防抖直接降级，`CONNECT` 跳过取消） | `warning` | processor |
| `IotProcessorProductCircuitOpen` | processor 侧的 product 熔断打开（`iot_processor_product_circuit_open`），`processor-uplink` 与 `processor-script-{pool}` 暂停拉取 | `warning` | processor |
| `IotCommandResendDegraded` | `iot_command_status_resend_degraded_total` 增长，或 `iot_command_timer_intent_lag_seconds{kind!="retry"} > 60` 持续 2 分钟（scheduler 不可用时等待补登记） | `warning` | command |
| `IotCommandTimerQuotaExceeded` | `iot_command_timer_quota_exceeded_total` 增长：某租户的未结束定时器达到 scheduler 配额，其意图被隔离退避 | `warning` | command |
| `IotSchedulerInternalCallsDenied` | `iot_scheduler_internal_calls_total{result="denied"}` 增长（SEC-120 例外的条件） | `warning` | scheduler |
| `IotSchedulerInternalCallsBurst` | 某调用方 10 分钟内登记或取消的条目数（按 `iot_scheduler_timer_operations_total` 分别统计）超过此前 1 小时平均值的 10 倍，且超过 5 万条；没有历史数据时平均值按 0 计（SEC-120 例外的条件）。按条目统计是因为一次调用可带 500 条 | `info`，`team: security` | scheduler |
| `IotSchedulerSupersededHigh` | processor 10 分钟内的登记条目中 `superseded` 超过 1000 条且占 20% 以上：断开登记大量失效，设备会停留在线，查会话 epoch 是否回退、最高版本是否被异常抬高 | `warning` | scheduler |
| `IotScriptRunnerUnavailable` | 任一调用方的某个池的调用方熔断打开（`iot_scriptclient_pool_circuit_open == 1`，按 `job`、`pool` 分组），或 `iot_processor_script_retry_total{reason="platform"}` 持续增长。processor 侧：该池租户的脚本消息转存 SCRIPT_RETRY 等待恢复；command 侧：同步调用返回 `UNAVAILABLE`，异步指令由终结扫描（CREATED）或 `retry` 定时器（QUEUED）重新投递 | `warning` | 调用方（processor、command） |
| `IotProcessorScriptRetryBufferLow` | SCRIPT_RETRY 有效缓冲时长（`iot_mq_stream_buffer_seconds{stream="SCRIPT_RETRY"}`）低于 10 分钟，且剩余容量低于 45%（租户过载的转存不会使剩余容量低于一半）；写满后 `processor-uplink` 暂停拉取，全部租户停顿。表达式见表后 | `critical` | processor |
| `IotProcessorScriptTenantOverloaded` | `iot_processor_script_retry_total{reason="tenant_overload"}` 持续增长 10 分钟：某租户的脚本过慢或流量过大，等不到名额或使 `processor-uplink` 积压，消息延后处理，超出转存上限的得到 6801；从 WARN 日志取得租户 | `warning` | processor |
| `IotProcessorDedupUnavailable` | `iot_processor_dedup_errors_total` 持续增长 5 分钟：去重窗口不可用，设备重发的事件可能重复入库 | `warning` | processor |
| `IotProcessorScriptOverrideStale` | `iot_processor_script_override_sync_failures_total` 持续增长 5 分钟：新的脚本熔断干预不能在全部副本生效 | `warning` | processor |
| `IotProcessorAuditResultFailing` | `iot_processor_audit_result_failures_total` 在 10 分钟内增长：脚本熔断的人工干预已执行，但结果审计没有写入，审计中只有「已请求」；按 ERROR 日志与控制表核对 | `warning` | processor |
| `IotConnectorRevocationDeadLetter` | `connector-dom-device` 或 `connector-dom-tenant` 有消息进入 DLQ（ADR-0035、[connector 设计](../design/connector.md) 第 6.6 节） | `critical` | connector |
| `IotConnectorReaperBacklog` | `max(iot_connector_expired_nodes) > 0` 持续 2 分钟：租约已过期的节点未回收完 | `warning` | connector |
| `IotConnectorUplinkAdmissionRejected` | `iot_connector_connects_total{result="uplink_unavailable"}` 5 分钟内增长，或任一分区 `iot_connector_uplink_partition_stalled == 1` 持续 1 分钟，或 `iot_connector_conn_events_pending` 超过 4000 持续 2 分钟：连接事件积压或新连接被拒绝准入 | `warning` | connector |
| `IotConnectorUplinkInvalid` | `iot_connector_uplink_results_total{result="invalid"}` 10 分钟内增长：connector 构造的信封不合规，相关设备的上行无法提交 | `critical` | connector |
| `IotConnectorRegistryUnavailable` | `iot_connector_lease_age_seconds > 15` 持续 1 分钟，或 `registry_unavailable` 占连接尝试 5% 以上持续 2 分钟 | `critical` | connector |
| `IotConnectorConnectionsNearLimit` | 连接数超过单节点上限的 85% 持续 10 分钟 | `warning` | connector |
| `IotConnectorAuthFailureBurst` | `iot_connector_connects_total{result="auth_failed"}` 超过基线 10 倍且 10 分钟内超过 5000 | `warning`，`team: security` | connector |
| `IotConnectorWatermarkRegression` | `iot_connector_revocation_watermark_regressions_total` 10 分钟内增长 | `warning`，`team: security` | connector |
| `IotConnectorReconcileStale` | `iot_connector_reconcile_age_seconds > 90` 持续 1 分钟 | `warning` | connector |
| `IotConnectorTenantSyncStale` | `iot_connector_tenant_sync_age_seconds > 900` 持续 1 分钟 | `warning` | connector |
| `IotConnectorTenantStateVersionJump` | `iot_connector_tenant_state_events_total{result="rejected_jump"}` 10 分钟内增长：租户状态事件可能是伪造的 | `critical`，`team: security` | connector |
| `IotConnectorCrlStale` | `iot_connector_crl_age_seconds > 900` 持续 1 分钟：X.509 新连接逐次查询 pki | `warning` | connector |
| `IotConnectorCrlRegressed` | `iot_connector_crl_regressed_issuers > 0`：该签发者的新连接全部被拒绝 | `critical` | connector |
| `IotConnectorConfigReloadFailed` | 证书或黑名单热更新失败，10 分钟内增长 | `warning` | connector |
| `IotCommandRrpcTimeoutWriteFailed` | `iot_command_rrpc_timeout_write_failures_total` 增长：同步调用超时写入失败，记录等待定时器或终结扫描置 TIMEOUT | `warning` | command |
| `IotCommandRetryBacklog` | `iot_command_timer_intent_lag_seconds{kind="retry"} > 60` 持续 10 分钟：有租户等待重试的指令超过每秒 200 条的限速，常见原因是大量在线设备没有订阅下行 Topic。scheduler 不可用时同样触发，此时 `IotCommandResendDegraded` 也在触发 | `warning` | command |
| `IotCommandOverdue` | `iot_command_overdue > 0` 持续 2 分钟：到期终结没有生效，指令停在未终结状态 | `critical` | command |
| `IotCommandStatsMissing` | `absent(iot_command_overdue)` 持续 5 分钟：运行统计没有执行，逾期、排队长度与意图积压的告警失效 | `warning` | command |
| `IotCommandTimerIntentQuarantined` | `iot_command_timer_intents{state="quarantined"} > 0`：scheduler 拒绝了登记内容，属于实现缺陷 | `warning` | command |
| `IotCommandQueueRebuildFailing` | `iot_command_queue_rebuilds_total{result="error"}` 增长，或 `iot_command_queue_markers_not_ready > 0` 持续 5 分钟：离线队列可能不完整 | `warning` | command |
| `IotCommandQueueLengthHigh` | `iot_command_queue_length > 1000000` 持续 10 分钟 | `warning` | command |
| `IotCommandDeliveryUnknown` | `iot_command_failures_total{reason="COMMAND_DELIVERY_UNKNOWN"}` 10 分钟内增加超过 100 | `warning` | command |
| `IotCommandReplyUnmatchedSpike` | 10 分钟内 `iot_command_reply_unmatched_total` 占应答的 20% 以上且超过 100 条；压测以无对应指令的应答补足流量时静默 | `warning` | command |
| `IotScriptCircuitOpen` | 脚本熔断打开（`iot_script_circuit_open_total` 增长）；调用方侧按任务和脚本池分组，10 分钟内 `iot_scriptclient_tenant_circuit_open_total` 增长或 `iot_scriptclient_suspect_total` 增长至少 5 次同样触发；处置为经调用方服务的管理入口手动打开或重置该键的熔断 | `warning` | script-runner（调用方侧条件由 processor、command 的规则覆盖） |
| `IotScriptTenantBusy` | `iot_script_rejections_total{reason="tenant_busy"}` 增长：某租户的脚本并发与排队超出配额，消息转存 SCRIPT_RETRY 延后处理，超出转存上限的得到 6801 | `warning` | script-runner |
| `IotScriptOverloaded` | `iot_script_rejections_total{reason="overloaded"}` 持续 2 分钟：副本准入、执行槽位或 CPU 不足，调用方转存重试 | `warning` | script-runner |
| `IotScriptSourceUnavailable` | `iot_script_source_loads_total{result="error"}` 持续 5 分钟：product 不可用或拒绝，未缓存的脚本不能执行 | `warning` | script-runner |
| `IotScriptSourceMismatch` | `iot_script_source_loads_total{result="mismatch"}` 增长：product 中的脚本内容损坏，该版本的上行消息进入 DLQ，须立即重新发布脚本 | `critical` | script-runner |
| `IotScriptWorkerCrash` | `iot_script_worker_exits_total{reason="crash"}` 增长：执行子进程因内存超限以外的原因异常退出 | `warning` | script-runner |
| `IotScriptWorkerStartFailing` | `iot_script_worker_start_failures_total` 持续增长 5 分钟：执行子进程反复不能启动，副本槽位减少或不就绪 | `warning` | script-runner |
| `IotScriptPodRestarting` | 同一实例 30 分钟内重启 2 次以上（`changes(process_start_time_seconds{job="script"}[30m]) > 1`） | `critical` | script-runner |
| `IotScriptInternalCallsDenied` | `iot_script_internal_calls_total{result="denied"}` 增长 | `warning` | script-runner |
| `IotSchedulerFireDelayHigh` | 定时器到期时延 SLO（99% ≤ 1 s）的多窗口燃烧率 | `warning` | scheduler |
| `IotSchedulerDispatchStalled` | `max(iot_scheduler_dispatch_lag_seconds) > 30` 持续 1 分钟：TIMERS 写满、PG 或平台账号不可用、标记失败，已到期的定时器没有投递 | `critical` | scheduler |
| `IotSchedulerShardUnowned` | 有持有者的分片少于 16 个（`iot_leader_is_leader{election=~"shard-[0-9]+[.]scheduler"}`），或没有样本，持续 1 分钟：副本或 NATS KV 不可用，或没有副本能访问 PostgreSQL | `critical` | scheduler |
| `IotSchedulerPendingHigh` | `sum(iot_scheduler_timers_pending) > 2000000` 持续 10 分钟：command 的取消意图积压，或登记方只登记不取消 | `warning` | scheduler |
| `IotSchedulerPurgeLagHigh` | `max(iot_scheduler_purge_lag_seconds) > 3600` 持续 30 分钟：已结束的定时器未及时清理 | `warning` | scheduler |
| `IotPushUpstreamDropped` | `iot_push_dropped_total{reason="upstream"}` 增长：某租户的 `rt` 订阅超出待处理上限 | `warning` | push |
| `IotPushSessionsSuspended` | 暂停推送的会话占比超过 10% 且多于 20 个，持续 5 分钟：device、iam 或 NATS 不可用 | `warning` | push |
| `IotPushCapacityNearLimit` | 连接数或设备订阅数超过单副本上限的 80%，持续 10 分钟 | `warning` | push |
| `IotPushInvalidMessages` | `iot_push_messages_total{result="invalid"}` 增长：发布方契约错误或伪造消息 | `warning` | push |
| `IotPushJWKSStale` | 距上次成功拉取 iam JWKS 超过 1 小时 | `warning` | push |
| `IotPushRevocationLagHigh` | `iot_push_revocation_lag_seconds` 的 P99 超过 5 秒，持续 10 分钟 | `warning` | push |
| `IotPushRevocationMissed` | push 的吊销或停用广播发生重置（`iot_iamclient_broadcast_resets_total`），或 `iot_push_revocation_evictions_total` 增长：该副本可能漏掉吊销，最晚在令牌到期时生效（≤ 15 分钟） | `warning` | push |

`IotProcessorScriptRetryBufferLow` 的表达式：

```promql
iot_mq_stream_buffer_seconds{stream="SCRIPT_RETRY"} < 600
and on ()
stream:iot_mq_remaining_bytes:min{stream_name="SCRIPT_RETRY"} / stream:iot_mq_limit_bytes:max{stream_name="SCRIPT_RETRY"} < 0.45
```

SLO 燃烧率告警（OBS-81），以及积压、outbox（MQ-73）、分区（PG-59）与 DLQ（MQ-61）告警各服务写法相同，条件见各设计的「监控告警」一节，上表不逐条列出：

| 服务 | SLO 燃烧率告警（`critical` / `warning`） | 其他通用告警 |
|---|---|---|
| connector | `IotConnectorConnectBudgetBurn`、`IotConnectorUplinkBudgetBurn` | — |
| processor | `IotProcessorLatencyBudgetBurn`、`IotProcessorApiAvailabilityBudgetBurn` | `IotProcessorConsumerLagHigh`；死信由 `IotMqDlqMessages` 覆盖 |
| data | `IotDataQueryAvailabilityBudgetBurn`、`IotDataQueryLatencyHigh`、`IotDataWriteLatencyBudgetBurn` | `IotDataWriterLagHigh`、`IotDataOutboxLagHigh`、`IotDataOutboxQuarantined`；死信由 `IotDataWriterDlq`、`IotDataTslDeadLetter` 覆盖 |
| command | `IotCommandApiAvailabilityBudgetBurn` | `IotCommandConsumerLagHigh`、`IotCommandOutboxLagHigh`、`IotCommandOutboxQuarantined`、`IotCommandPartitionShortage`、`IotCommandPartmanStalled`、`IotCommandDlqMessages` |
| scheduler | `IotSchedulerInternalAvailabilityBudgetBurn`、`IotSchedulerInternalLatencyBudgetBurn`（只有 `warning`） | `IotSchedulerOutboxLagHigh`、`IotSchedulerOutboxQuarantined` |
| script-runner | `IotScriptAvailabilityBudgetBurn`、`IotScriptLatencyBudgetBurn` | — |
| push | `IotPushAvailabilityBudgetBurn`（握手可用性）、`IotPushDeliveryLatencyBudgetBurn`（投递时延） | — |

#### P3 业务指标

以下各行由前缀和指标名拼接，`_total` 为计数器。时延、耗时、候选数和风暴桶成员数用直方图，当前存量、进度、时刻和最老等待用 gauge。协议和渠道只记录枚举，禁止把消息 ID、用户、租户、组名、地址、查询正文或供应商原始错误放入业务标签。分区序号、流与 durable 名由部署配置限定。

使用 `pkg/metrics.NewScope` 的指标在注册时按 `Enum` 白名单和未知值 `other` 计算上界，直方图也计入 +Inf、sum 和 count。单指标超过 1000 条序列则启动失败。转发耗时上限为 15 种协议 × 6 个阶段 × 11 条序列 = 990，通知目标计数上限为 10 种渠道 × 9 种状态 × 8 种原因 = 720。计数器预建零值，最近扫描和探测结果只在采集后登记。缺少采集结果按未知处理。

processor 的来源分区展示 0～7，其他归入 `other`，用量取该组最大值。脚本池保留配置中的前 64 个，其余归入 `*`。业务判断始终使用原分区和原池。按桶上界计算，计划大小最多 9 × 3 × 24 = 648 条序列，核验耗时最多 9 × 6 × 11 = 594 条，凭证大小最多 (9 + 65) × 10 = 740 条。

| 前缀 | 指标名与标签 | 口径 |
|---|---|---|
| `iot_app_` | `ready`、`readiness_timestamp_seconds` | 最近一次真实 `/readyz` 结果和完成时刻。抓取指标不发起依赖检查。看板同时检查 `up` 和最近 60 秒内是否有结果 |
| `iot_mq_` | `consumer_stream_paused{stream,consumer}` | 当前副本对流与 durable 的主动暂停。只有所有活跃副本均暂停才抑制该流对应的积压与停止确认告警。保留 P2 的 `consumer_paused{consumer}` |
| `iot_scheduler_` | `clock_skew_seconds`、`cron_future_partitions`、`cron_pending`、`cron_oldest_pending_seconds`、`cron_due_lag_seconds`、`cron_blocked`、`cron_orphans`、`cron_inspection_failed` | 数据库与本地绝对时差、连续未来月数、待投、到期未决、孤儿与最近巡检未完成的持有分片数 |
| `iot_scheduler_` | `cron_decisions_total{owner,policy,result}`、`cron_publish_total{owner,result}`、`cron_queries_total{method,result}`、`cron_fire_delay_seconds`、`cron_publish_duration_seconds` | 权威决定和查询，周期快照从应投到总线确认的时延与单批发布耗时分别计量 |
| `iot_iam_` | `grant_checks_total{caller,result}`、`notification_resolutions_total{result}`、`security_samples_total{result}` | 每批授权复核和收件人解析结果，登录安全分钟样本 |
| `iot_connector_`、`iot_device_`、`iot_pki_` | 依次为 `security_reports_total{result}`、`security_windows_total{result}`、`security_samples_total{result}` | 上报、按启动实例检查覆盖的安全窗口、证书采样 |
| `iot_command_` | `rule_dispatch_total{trigger,result}` | 规则控制的复核及写出结果，单列摘要冲突与代次倒退 |
| `iot_processor_` | `rule_points_total{result}`、`ingest_failures_total{stage}`、`ingest_plan_usage_ratio{partition}`、`ingest_plan_memory_bytes{class}` | 属性点资格、来源证明故障、分区计划水位和在途预留 |
| `iot_processor_` | `ingest_plan_bytes_total{partition,phase}`、`ingest_plan_parts_total{partition,phase}`、`ingest_verified_total{partition}`、`ingest_receipts_total{source}`、`ingest_receipt_items_total{source}` | 计划字节和片数、闭合确认、已发布凭证批次和源序号数 |
| `iot_processor_` | `ingest_plan_reads_total{partition,reason}`、`ingest_plan_size_bytes{partition,phase}`、`ingest_receipt_size_bytes{source,partition,pool}`、`ingest_verification_seconds{partition,result}` | 结果回读、完整计划与凭证大小的直方图、含排队的边界核验时延。上行凭证按分区、脚本重试按池统计 |
| `iot_data_` | `ingest_checkpoint_ready`、`ingest_checkpoint_age_seconds`、`ingest_missing_sequences{source}`、`coverage_gaps_total{source,cause}` | 完整截点可用性、距截点时间、冻结目标内的未证序号、留存缺口 |
| `iot_data_` | `ingest_receipts_total{result}`、`ingest_merged_blocks_total`、`ingest_receipt_duration_seconds`、`mirror_records_total{result}`、`mirror_delay_seconds`、`rule_exec_records_total{result}`、`rule_exec_delay_seconds` | 凭证、镜像和执行摘要独立写入。摘要时延从原记录时刻算至确认 |
| `iot_data_` | `analysis_scanned_rows_total{query}`、`analysis_fallback_total{cause}`、`status_prefix_at_risk`、`status_prefix_invalid_total{cause}`、`aggregate_parts_total{result}`、`grants_total{operation,result}` | 分析回读、状态前缀失效预警、分片重建与访问复核 |
| `iot_data_` | `rollup_delay_seconds{granularity}`、`rollup_windows_total{granularity,result}`、`rollup_overdue{granularity}`、`rollup_scan_timestamp_seconds{granularity}`、`rollup_integrity_errors_total{kind}` | 小时和日汇总分开计算，补算仅计入窗口状态。逾期存量与最近一次完整扫描同时报告 |
| `iot_data_` | `export_duration_seconds{format,result}`、`export_stage_bytes_total{stage}`、`archive_checks_total{result}`、`orphan_findings_total{kind}`、`last_inspection_timestamp_seconds` | 导出终态、实际写入量、原始摘要核销和巡检 |
| `iot_rule_` | `engine_candidates{source}`、`engine_duration_seconds{stage}`、`engine_decisions_total{kind,result}`、`engine_state_total{operation,result}`、`engine_late_seconds{kind}` | 候选命中、内核各阶段耗时与判定、投影修复、迟到 |
| `iot_rule_` | `scope_lag_seconds`、`scope_gaps_total{reason}`、`catalog_blocked_total{reason}`、`pending{kind}`、`pending_oldest_seconds{kind}`、`cleanup_rows_total{table,result}`、`guard_rejected_total{reason}` | 范围一致性、待办逾期、清理和主动保护 |
| `iot_rule_` | `source_gaps_total{scope,reason}`、`source_resumes_total{operator}`、`source_sealed{stream,durable}` | 已登记的来源缺口，按单台设备、整个分区和内部流区分。因缺口重新计时的窗口。已封存的来源，值恒为 1，流名随分区数变化，只在封存期间有序列 |
| `iot_rule_` | `decision_seconds{source,result}`、`first_dispatch_seconds{kind,result}`、`sli_total{objective,result}`、`actions_total{kind,result}`、`attempts_total{kind,result}` | 首次合法决策、就绪动作首投和订阅索引各结算一次。逻辑动作和物理尝试分计 |
| `iot_rule_` | `archive_checks_total{result}`、`archive_repairs_total{result}`、`archive_pending_bytes`、`archive_reserved_bytes`、`archive_gaps` | 归档核销、按原文修复、未核销总量与预留上限 |
| `iot_rule_` | `sink_dispatch_total{stage,result}`、`sink_dispatch_oldest_seconds{stage}`、`sink_attempts_total{protocol,result}`、`sink_duration_seconds{protocol,stage}`、`sink_budget_ratio{scope,unit}`、`sink_circuits{state}`、`sink_authorization_total{result}` | 转发视图区分发布、接管、物理发送和回报。MQTT 5 的 PUBACK 0x10 单独计为 `result=no_subscribers` 并告警。按目标、租户和组报告最大预算比例 |
| `iot_rule_` | `sub_index_seconds{result}`、`sub_index_pending`、`sub_index_oldest_seconds`、`sub_gaps_total{reason}`、`sub_requests_total{operation,result}`、`sub_receipts_total{result}`、`sub_sessions` | 订阅索引、缺口、租约回执与实时会话 |
| `iot_alarm_` | `signal_total{kind,result}`、`signal_duration_seconds{result}`、`signal_sli_total{result}`、`pending_age_seconds{kind}`、`change_counter_lock_seconds{phase}`、`instance_changes_total{change,level}` | 信号接管、最老逾期、变更流水锁等待与持有、已提交的实例变更 |
| `iot_alarm_` | `decisions_total{stage,reason}`、`timer_total{kind,result}`、`bucket_members{stage}`、`notification_total{state,reason}`、`integrity_errors_total{kind}`、`realtime_errors_total{kind}` | 降噪决策、定时意图、已封桶成员、通知修订、完整性异常与提交后提示失败 |
| `iot_notify_` | `requests_total{source,result}`、`targets_total{channel,state,reason}`、`attempts_total{channel,operation,result}`、`receipts_total{channel,result}`、`merged_members_total{channel}`、`integrity_failures_total{stage}` | 接管、目标状态变化、物理尝试、回证、合并节省量与证据异常 |
| `iot_notify_` | `ready_age_seconds{kind,channel}`、`unresolved{channel,reason}`、`inbox_duration_seconds{result}`、`dispatch_delay_seconds{channel,result}`、`sli_total{objective,result}` | 已就绪的最老等待、待查证存量、首次入箱和首次调度。超时未完成也计入 SLI 失败 |
| `iot_notify_` | `batch_targets{channel,objective,role}`、`batch_scan_timestamp_seconds` | 按首次尝试批次去重后的成功数与合格分母，分别统计接收、送达、回证覆盖和已读。未知保留在对应分母，附最近完整扫描时刻 |
| `iot_alarm_`、`iot_notify_` | `internal_calls_total{caller,method,result}` | 内部调用的身份和方法授权结果，未登记的身份归入 unknown |
| `iot_rule_`、`iot_alarm_`、`iot_notify_` | `future_partitions` | 所需月表共有的连续未来完整月数 |
| `iot_push_` | `p3_update_age_seconds{kind}`、`p3_dropped_total{kind,reason}` | 告警、平台告警、站内信、任务更新提示的时延和丢弃 |

#### 遥测日志指标

由 `pkg/mq/telemetry` 声明，仅在启用遥测日志时注册，值班入口见[手册](../ops/runbooks/telemetry/README.md)。`reader` 取三个读者名和表示处理器的 `processor`，`writer` 取 `connector` 与 `processor`。每个指标最多 4 × 分区数条序列。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_telemetry_frame_records`、`iot_telemetry_frame_bytes` | histogram | `writer` | 每帧条数和压缩后的字节数 |
| `iot_telemetry_reader_lag_frames`、`iot_telemetry_reader_lag_seconds` | gauge | `reader`、`partition` | 尚未处理的帧数，以及正在处理的帧距写入的时长。读者没有持久消费者，用它代替消费积压，也作为扩缩容依据（OBS-15）。让出分区时删除序列 |
| `iot_telemetry_partition_held`、`iot_telemetry_partition_stalled` | gauge | `reader`、`partition` | 本副本是否持有分区，持有的分区是否停止前进 |
| `iot_telemetry_commit_conflicts_total` | counter | `partition` | 写入标准化日志时末尾序号不符的次数 |
| `iot_telemetry_diverted_total`、`iot_telemetry_exhausted_total` | counter | `reader` | 转存到重试流和用尽次数后转入死信的记录数 |
| `iot_telemetry_gaps_total` | counter | `reader` | 确认丢失的帧数，第一次出现缺口时才有样本，告警须覆盖首次出现 |
| `iot_telemetry_open_records`、`iot_telemetry_open_oldest_seconds` | gauge | `reader` | 没有结论的未决数和最早一条的时长 |
| `iot_telemetry_buffer_seconds` | gauge | `kind`、`partition` | 裁剪时估算的剩余缓冲。裁剪停止后不再更新，告警改用 NATS 导出器的 `iot_mq_stream_buffer_seconds` |
| `iot_telemetry_last_trim_timestamp_seconds` | gauge | — | 最近一次完整裁剪检查的时刻。不负责裁剪的进程恒为 0，查询取最大值 |
| `iot_connector_telemetry_frames_total` | counter | `result` | 接入帧的提交结果：`committed`、`unavailable`、`invalid` |
| `iot_connector_telemetry_partitions`、`iot_connector_telemetry_switch_age_seconds` | gauge | — | 本节点写入日志的分区数，以及距上次成功读到开关的时长 |

处理时延沿用 `iot_processor_process_duration_seconds{source="telemetry"}`，落库时延沿用 `iot_data_writer_end_to_end_seconds`，因此两条链路共用同一组 SLO。

### 2.4 exemplar

- **OBS-20 必须**：延迟 histogram 与关键计数器通过 `metrics.ObserveCtx` / `metrics.AddCtx` 记录：当前 span 已采样时自动附带 `trace_id` exemplar；`metrics.Handler` 以 OpenMetrics 格式输出 `/metrics`（否则 exemplar 不会暴露）。
- HTTP 入口的中间件顺序为 `RequestID → Tracing → Metrics → AccessLog → Recover`：`Tracing` 在外层先创建 span，`Metrics` 才能为 `iot_http_*` 附带 exemplar，访问日志才带 `trace_id`（`pkg/httpx` 的 `Tracing` 文档注释，示例见 `test/obsdemo`）。
- Prometheus 开启 `exemplar-storage`，Grafana 的 Prometheus 数据源配置 exemplar 跳转到 Tempo。
- 对于批量处理的 MQTT PUBLISH，`iot_processor_messages_total{result}` 的 exemplar 使用该信封原有的已采样 trace。受控 DEBUG 诊断使用同一 trace 下的 `processor.UplinkResult` span，并通过 link 关联批次。日志只增加 `mid` 和低基数 `result` 用于逐条核对。[观测验收](../../deploy/observability/README.md) 同时验证成功与设备错误两条路径。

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
| 设备数据面（10 万 msg/s 级） | connector 用 `otelx.StartDeviceMessage` 清除外部父上下文和 baggage，普通消息按 `app.telemetry.sample_ratio` 采样（默认 1%）。只有服务端核验的产品调试配置可强制头部采样。下游服务 `ParentBased` 跟随 | 同上，作用于已采样的部分 |

- 按 OBS-43，`pkg/mq` 给 NATS 批次建立独立追踪，通过 span link 关联每条有效输入。`pkg/otelx` 只对启动时同时具备 `SpanKindConsumer`、`messaging.system=nats`、`messaging.operation.type=process` 和正整数 `messaging.batch.message_count` 的根 span 应用批次策略。这些属性由消费端设置。
- 有效链接中任意一条已采样，就采样整个批次，并按上限保留所有有效输入链接，包括未采样的输入。若有效链接全部未采样，就跳过该批次。忽略无效链接，缺少有效来源或其他带链接的根沿用本地比例。批次根使用新的 trace ID，不从某条链接继承父级或 `tracestate`。有真实父级时始终由 `ParentBased` 决策。
- 批次越大，包含已采样消息的概率越高。评估 Collector 容量时要包含混合批次及其子调用。为覆盖 data-writer 单批最多 1,000 条消息，`otelx.Setup` 将每个 span 默认保留的链接上限从 SDK 的 128 调至 1,000，采样大批次时会增加内存与 OTLP 导出量。
- 显式整数配置 `OTEL_SPAN_LINK_COUNT_LIMIT` 优先，`0` 表示不记录链接，负数沿用 SDK 的无限制语义。缺省、空值、非整数或溢出时使用 1,000。SDK 先检查完整输入并决定采样，再按上限保留链接。缩小上限会丢失部分关联。
- 默认比例以压测结果校准，在配置中调整，不改代码。
- 未被采样的设备消息仍可通过指标、日志和落库的数据排查。产品功能「按 mid 查全链路」（TDengine `msg_log`）默认只覆盖处理异常与模拟的报文，产品开启调试时覆盖全部报文（ADR-0054）。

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
| `info` | 供参考 | 不通知，只在看板展示；带 `team: security` 的送安全值班 |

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
    description: "设备 PUBLISH 从接收至全部事件取得发布确认在 1 秒以内的比例"
    sli:
      events:
        error_query: >-
          sum(rate(iot_processor_process_duration_seconds_count[{{.window}}]))
          - sum(rate(iot_processor_process_duration_seconds_bucket{le=~"1([.]0)?"}[{{.window}}]))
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

P3 的规则输入、生成脚本、看板和部署约束见[观测配置](../../deploy/observability/README.md)。每个预算按可计事件的原始样本在 30 天内加权，窗口没有合格流量时不计算达标率。告警详情按 `runbook_url` 进入对应服务的操作手册，发布和恢复顺序见 [P3 升级与恢复](../ops/p3-upgrade.md)。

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
