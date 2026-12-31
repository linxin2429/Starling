# iam runbook 索引

iam 的告警规则在 `deploy/observability/prometheus/rules/iam.rules.yaml`（group `iot-iam`），看板为 Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`），SLO 规格在 `deploy/observability/slo/iam.yaml`。每条告警的 `runbook_url` 指向本目录中以告警名 kebab-case 命名的文件。

## 告警

| 告警 | 级别 | 路由 | 触发信号 |
|---|---|---|---|
| [IotIamLoginFailureSpike](iot-iam-login-failure-spike.md) | warning | 平台值班 | 登录失败率 > 50% 且 > 5 次/秒 |
| [IotIamRefreshReuseSpike](iot-iam-refresh-reuse-spike.md) | warning | 平台值班 | refresh token 重放 > 0.5 次/秒 |
| [IotIamPasswordHashSaturation](iot-iam-password-hash-saturation.md) | warning | 平台值班 | argon2id 并发占用率 ≥ 80% |
| [IotIamAuditConsumerLagHigh](iot-iam-audit-consumer-lag-high.md) | warning | 平台值班 | `iam-audit` 积压持续增长 |
| [IotIamAuditConsumerEnsureFailing](iot-iam-audit-consumer-ensure-failing.md) | critical | 平台值班 | `iam-audit` 确保 durable 持续失败超过 5 分钟 |
| [IotIamAuditDLQ](iot-iam-audit-dlq.md) | critical | 平台值班 | 审计消息进入 `dlq.iam.iam-audit` |
| [IotIamOutboxLagHigh](iot-iam-outbox-lag-high.md) | critical | 平台值班 | outbox 最老未发布记录 > 60 秒 |
| [IotIamOutboxQuarantined](iot-iam-outbox-quarantined.md) | critical | 平台值班 | outbox 有被隔离的记录 |
| [IotIamPartitionShortage](iot-iam-partition-shortage.md) | critical | 平台值班 | 未来分区 < 2 |
| [IotIamPartmanStalled](iot-iam-partman-stalled.md) | warning | 平台值班 | 分区维护 3 小时内没有成功运行 |
| [IotIamAccessKeyResolveBurst](iot-iam-access-key-resolve-burst.md) | info | 安全值班 | 访问密钥解析超过每十分钟 6000 次且超过基线十倍 |
| [IotIamAccessKeyResolveDenied](iot-iam-access-key-resolve-denied.md) | critical | 平台值班（由值班人通知安全值班） | 内部接口越权调用（可能的横向移动） |
| [IotIamPlatformAdminLogin](iot-iam-platform-admin-login.md) | info | 安全值班（`team: security`） | 平台超级管理员登录 |
| [IotIamPlatformLoginFailures](iot-iam-platform-login-failures.md) | warning | 安全值班（`team: security`） | 平台租户登录失败或锁定 |
| [IotIamAuditTenantMismatch](iot-iam-audit-tenant-mismatch.md) | warning | 平台值班 | 审计主键被其他租户占用 |
| [IotIamLoginStateCleanupFailures](iot-iam-login-state-cleanup-failures.md) | warning | 平台值班 | 删除用户后清理 Valkey 登录状态失败 |
| [IotIamValkeyFallback](iot-iam-valkey-fallback.md) | warning | 平台值班 | 认证路径降级到进程内状态 |
| [IotIamLoginAvailabilityBudgetBurn](iot-iam-login-availability-budget-burn.md) | critical / warning | 平台值班 | 登录可用性 SLO（99.9%）燃烧率 |
| [IotIamLoginLatencyBudgetBurn](iot-iam-login-latency-budget-burn.md) | critical / warning | 平台值班 | 登录延迟 SLO（≤ 500ms 占比 99%）燃烧率 |
| [IotIamInternalAvailabilityBudgetBurn](iot-iam-internal-availability-budget-burn.md) | critical / warning | 平台值班 | 内部 RPC 可用性 SLO（99.95%）燃烧率 |
| [IotIamInternalLatencyBudgetBurn](iot-iam-internal-latency-budget-burn.md) | critical / warning | 平台值班 | 内部 RPC 延迟 SLO（≤ 50ms 占比 99%）燃烧率 |

燃烧率告警与 Sloth 默认（google-30d）一致，每个告警名有两条规则：critical 为 1h / 5m 超过 14.4 倍或 6h / 30m 超过 6 倍；warning 为 1d / 2h 超过 3 倍或 3d / 6h 超过 1 倍。

## 运维手册

| 手册 | 用途 |
|---|---|
| [首次引导](first-bootstrap.md) | 发布顺序 `iotctl nats init` → `iam migrate up` → `iam bootstrap` → `iam serve`，超级管理员首次改密 |
| [保留存量租户限额](quota-preserve.md) | 升级 IAM 后核对并补齐旧上限，排查仍超额的用户与应用 |
| [调整租户限额与存储档位](tenant-quota-change.md) | 核对超额、替换覆盖值、换套餐、确认换档生效与回退 |
| [break-glass 解锁](break-glass-unlock.md) | 无法经 API 解锁时执行 `iam user unlock` |
| [平台租户白名单恢复](platform-allowlist-recovery.md) | 平台租户登录白名单误配后直连数据库修正 |
| [密钥轮换](key-rotation.md) | 用户令牌、内部主体令牌、refresh、分页、HMAC、KEK / DEK |
| [SK 泄露处置](access-key-leak.md) | `DeleteAccessKey` / `DisableApp` 与泄露期间的操作复核 |
| [padm 操作每周复核](platform-admin-review.md) | 平台审计管理员复核平台人员的登录与跨租户操作 |

## 本地环境约定

- 命令中的 `docker compose --project-directory deploy/compose --env-file deploy/compose/.env` 与 Makefile 的 `$(COMPOSE)` 等价。
- iam 的一次性子命令用 `--profile infra --profile demo run --rm --no-deps iam-migrate <子命令>`，与 `iam serve` 共用配置与 secret。iam 的服务依赖 infra 的服务，只启用 demo 时 compose 会报 `depends on undefined service`。`iam dek rewrap` 使用只有它注入平台连接的 `iam-dek-rewrap` 服务，见[密钥轮换](key-rotation.md)。
- nats-box 等工具直接 `run --rm nats-box <命令>`，不带 `--profile`（[本地环境](../../local-environment.md)第 4 节）。
- iam 的宿主端口（`.env.example`）：HTTP 18081、gRPC 19001、管理端口 19091（`/readyz`、`/metrics`）。
- 本地不设值班，告警投递到 Mailpit（`http://127.0.0.1:8025`）；各 runbook 第 4 节的时限适用于生产环境。

## 相关链接

- [iam 设计](../../../design/iam.md) §13（可靠性）、§14（安全）、§15（监控告警）、§18（发布与回滚）
- [runbook 模板](../../../templates/runbook.md)、[可观测性规范](../../../standards/observability.md) §6

## P3 交接与告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [iam.rules.yaml](../../../../deploy/observability/prometheus/rules/iam.rules.yaml)。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotIamGrantCheckErrors](iot-iam-grant-check-errors.md) | warning | 平台值班 | 授权复核的依赖错误比例偏高 |
| [IotIamNotificationAccessDenied](iot-iam-notification-access-denied.md) | critical | 安全值班 | 通知解析接口拒绝了调用 |
