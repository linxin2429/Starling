# apigw runbook 索引

apigw 的告警规则在 `deploy/observability/prometheus/rules/apigw.rules.yaml`（group `iot-apigw`，promtool 单测在 `rules/tests/apigw.rules.test.yaml`），看板为 Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`），SLO 规格在 `deploy/observability/slo/apigw.yaml`。每条告警的 `runbook_url` 指向本目录中以告警名 kebab-case 命名的文件；`IotApigwDomainConsumerNak` 与 `IotApigwDomainConsumerStuck` 共用一份。

## 告警

| 告警 | 级别 | 路由 | 触发信号 |
|---|---|---|---|
| [IotApigwAvailabilityBudgetBurn](iot-apigw-availability-budget-burn.md) | critical / warning | 平台值班 | 北向可用性 SLO（非 5xx 占比 99.9%）燃烧率 |
| [IotApigwLatencyBudgetBurn](iot-apigw-latency-budget-burn.md) | critical / warning | 平台值班 | 北向延迟 SLO（≤ 1s 占比 99%）燃烧率 |
| [IotApigwStateStoreUnavailable](iot-apigw-state-store-unavailable.md) | critical | 平台值班 | Valkey 状态读写持续失败（已认证请求 fail closed） |
| [IotApigwTenantStateRebuildFailing](iot-apigw-tenant-state-rebuild-failing.md) | critical | 平台值班 | 租户状态表全量重建连续 10 分钟失败 |
| [IotApigwTenantStateVersionJump](iot-apigw-tenant-state-version-jump.md) | critical | 安全值班（`team: security`） | 版本跳变超过上限的租户事件被拒（可能伪造） |
| [IotApigwUnknownTenant](iot-apigw-unknown-tenant.md) | warning | 平台值班 | 回源后仍未知的租户（503） |
| [IotApigwDomainConsumerStuck](iot-apigw-domain-consumer-stuck.md) | critical | 平台值班 | `apigw-dom-*` 有未投递或未确认的消息，或 durable 确保持续失败 |
| [IotApigwDomainConsumerNak](iot-apigw-domain-consumer-stuck.md) | warning | 平台值班 | `apigw-dom-*` 处理失败重投 |
| [IotApigwRevocationLagHigh](iot-apigw-revocation-lag-high.md) | warning | 平台值班 | 吊销生效延迟 P99 > 5 秒 |
| [IotApigwTenantStateLagHigh](iot-apigw-tenant-state-lag-high.md) | warning | 平台值班 | 租户状态生效延迟 P99 > 5 秒 |
| [IotApigwConsumerDLQ](iot-apigw-consumer-dlq.md) | critical | 平台值班 | 领域事件进入 `dlq.apigw.*` |
| [IotApigwRevocationEpochReset](iot-apigw-revocation-epoch-reset.md) | warning | 安全值班（`team: security`） | 吊销表纪元被写入（missing / consumer_gap / dlq） |
| [IotApigwAccessKeyResolveUnavailable](iot-apigw-access-key-resolve-unavailable.md) | warning | 平台值班 | `ResolveAccessKey` 不可用（iam 或 KMS） |
| [IotApigwAccessKeyResolveThrottled](iot-apigw-access-key-resolve-throttled.md) | warning | 安全值班（`team: security`） | AK 回源持续超过全局限额（疑似随机 AK 洪泛） |
| [IotApigwJWKSStale](iot-apigw-jwks-stale.md) | warning | 平台值班 | iam JWKS 超过 1 小时未刷新成功 |
| [IotApigwSignatureFailureSpike](iot-apigw-signature-failure-spike.md) | warning | 安全值班（`team: security`） | AK/SK 签名失败 > 5 次/秒且 > 20% |
| [IotApigwRateLimitFallback](iot-apigw-rate-limit-fallback.md) | warning | 平台值班 | 限流降级到进程内 |
| [IotApigwOutboundTokenMissing](iot-apigw-outbound-token-missing.md) | critical | 安全值班（`team: security`） | 出站调用没有认证结果（实现缺陷） |
| [IotApigwDelegationAuditFailing](iot-apigw-delegation-audit-failing.md) | warning | 安全值班（`team: security`） | 代租户审计发布失败 |
| [IotApigwIdempotencyRecordFailed](iot-apigw-idempotency-record-failed.md) | warning | 平台值班 | 幂等结果写入失败 |
| [IotApigwIdempotencyQuotaExceeded](iot-apigw-idempotency-quota-exceeded.md) | warning | 平台值班 | 幂等预算持续耗尽 |

燃烧率告警与 Sloth 默认（google-30d）一致，每个告警名有两条规则：critical 为 1h / 5m 超过 14.4 倍或 6h / 30m 超过 6 倍；warning 为 1d / 2h 超过 3 倍或 3d / 6h 超过 1 倍。

相关的基础设施告警：[IotInfraValkeyMemoryHigh](../infra/iot-infra-valkey-memory-high.md)（Valkey 写满时 apigw 的吊销与封禁写入全部失败）、[IotInfraValkeyDown](../infra/iot-infra-valkey-down.md)。

## 运维手册

| 手册 | 用途 |
|---|---|
| [状态表恢复](state-table-recovery.md) | `apigw revocation reset-epoch`（新纪元只在命令输出中）、删除单个用户的 uv 键、删除整个租户封禁哈希 |
| [内部令牌密钥轮换](principal-token-key-rotation.md) | apigw 签发内部主体令牌的私钥（`principal_token.active`）轮换顺序 |

## 本地环境约定

- 命令中的 `docker compose --project-directory deploy/compose --env-file deploy/compose/.env` 与 Makefile 的 `$(COMPOSE)` 等价。
- apigw 的一次性子命令用 `--profile infra --profile demo run --rm --no-deps apigw <子命令>`，与 `apigw serve` 共用配置（`/etc/iot/apigw.yaml`）与 secret。
- Valkey 中 apigw 的键用 ACL 用户 `apigw` 访问（只能访问 `iot:apigw:*`、`iot:rl:apigw:*`、`iot:nonce:apigw:*`，不能 `SCAN`）；需要遍历时用 default 用户（`$IOT_VALKEY_PASSWORD`）。
- apigw 的宿主端口（`.env.example`）：北向 HTTP 18082、管理端口 19092（`/readyz`、`/metrics`）。
- 本地不设值班，告警投递到 Mailpit（`http://127.0.0.1:8025`），安全类告警的收件人为 `security-oncall@iot.local`；各 runbook 第 4 节的时限适用于生产环境。

## 相关链接

- [apigw 设计](../../../design/apigw.md) §5.6～§5.7（吊销与租户状态）、§7.1（Valkey key）、§12（可靠性）、§13（安全）、§14（监控告警）、§17（发布与回滚）
- [ADR-0031](../../../adr/0031-apigw-state-loss-detection-and-recovery.md)、[ADR-0032](../../../adr/0032-apigw-delegation-read-audit.md)、[ADR-0027](../../../adr/0027-internal-principal-token-keys.md)
- [runbook 模板](../../../templates/runbook.md)、[可观测性规范](../../../standards/observability.md) §6
