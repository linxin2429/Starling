# product runbook 索引

product 的告警规则在 `deploy/observability/prometheus/rules/product.rules.yaml`（group `iot-product`），看板为 Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`），SLO 规格在 `deploy/observability/slo/product.yaml`。每条告警的 `runbook_url` 指向本目录中以告警名 kebab-case 命名的文件。

## 告警

| 告警 | 级别 | 路由 | 触发信号 |
|---|---|---|---|
| [IotProductInternalAvailabilityBudgetBurn](iot-product-internal-availability-budget-burn.md) | critical / warning | 平台值班 | 内部接口可用性 SLO（99.9%）燃烧率 |
| [IotProductInternalLatencyBudgetBurn](iot-product-internal-latency-budget-burn.md) | critical / warning | 平台值班 | 内部接口延迟 SLO（≤ 100ms 占比 99%）燃烧率 |
| [IotProductApiAvailabilityBudgetBurn](iot-product-api-availability-budget-burn.md) | critical / warning | 平台值班 | 对外接口可用性 SLO（99.9%）燃烧率 |
| [IotProductInternalCallsDenied](iot-product-internal-calls-denied.md) | warning | 平台值班（疑似横向移动时通知安全值班） | 服务主体调用内部接口被调用方白名单拒绝 |
| [IotProductSignatureFailureSpike](iot-product-signature-failure-spike.md) | warning | 平台值班 | 10 分钟内签名校验失败占比 > 50% 且 > 100 次 |
| [IotProductSecretRevealBurst](iot-product-secret-reveal-burst.md) | info | 安全值班（`team: security`） | 1 小时内查看 `productSecret` > 20 次 |
| [IotProductKeyCollision](iot-product-key-collision.md) | warning | 平台值班 | `productKey` 生成冲突 |
| [IotProductScriptCheckUnavailable](iot-product-script-check-unavailable.md) | warning | 平台值班 | 发布解析脚本时持续无法调用检查服务 |
| [IotProductTslStorageQuotaHit](iot-product-tsl-storage-quota-hit.md) | info | 看板 | 租户物模型存储达到配额 |
| [IotProductTslRateLimited](iot-product-tsl-rate-limited.md) | info | 看板 | 物模型或解析脚本操作 10 分钟内被限流 > 50 次 |
| [IotProductClientRevisionRegression](iot-product-client-revision-regression.md) | warning | 平台值班 | 下游产品缓存遇到权威 revision 回退 |
| [IotProductOutboxLagHigh](iot-product-outbox-lag-high.md) | warning | 平台值班 | outbox 最老未发布记录 > 60 秒，持续 5 分钟 |
| [IotProductOutboxQuarantined](iot-product-outbox-quarantined.md) | warning | 平台值班 | outbox 有被隔离的记录 |

燃烧率告警与 Sloth 默认（google-30d）一致，每个告警名有两条规则：critical 为 1h / 5m 超过 14.4 倍或 6h / 30m 超过 6 倍；warning 为 1d / 2h 超过 3 倍或 3d / 6h 超过 1 倍。info 级别不通知（Alertmanager 的 info 黑洞路由），带 `team: security` 的除外。

## 本地环境约定

- 命令中的 `docker compose --project-directory deploy/compose --env-file deploy/compose/.env` 与 Makefile 的 `$(COMPOSE)` 等价。
- product 的一次性子命令用 `--profile infra --profile demo run --rm --no-deps product-migrate <子命令>`，与 `product serve` 共用配置与 secret。
- nats-box 等工具直接 `run --rm nats-box <命令>`，不带 `--profile`（[本地环境](../../local-environment.md)第 4 节）。
- product 的宿主端口（`.env.example`）：gRPC 19003、管理端口 19093（`/readyz`、`/metrics`）；没有业务 HTTP 端口，北向 REST 经 apigw（18082）。
- 本地不设值班，告警投递到 Mailpit（`http://127.0.0.1:8025`）；各 runbook 第 4 节的时限适用于生产环境。

## 上线前核对服务标识符

发布 P2 前，在各环境使用只读事务，按租户设置 `app.tenant_id` 后核查现有物模型台账。命中时服务请求的 Topic 会被设备识别为应答。通知对应租户改用新标识符，保留已发布的台账，既有版本仍可继续发布。

```sql
SELECT l.product_id, e->>'path' AS service
FROM product_tsl_ledger AS l
CROSS JOIN LATERAL jsonb_array_elements(l.ledger->'elements') AS e
WHERE l.tenant_id = current_setting('app.tenant_id')::uuid
  AND e->>'kind' = 'service'
  AND right(e->>'path', 6) = '_reply'
ORDER BY l.product_id, service;
```

## 相关链接

- [product 设计](../../../design/product.md) §6.3（下游读取与缓存失效）、§13（可靠性）、§14（安全）、§15（监控告警）、§18（发布与回滚）
- [runbook 模板](../../../templates/runbook.md)、[可观测性规范](../../../standards/observability.md) §6
