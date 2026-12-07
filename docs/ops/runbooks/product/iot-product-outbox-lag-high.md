# Runbook：IotProductOutboxLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductOutboxLagHigh`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（部署单元：product，后台组件 outbox relay，leader 键 `outbox.product`） |
| 严重级别 | warning |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「outbox 与事件」分组 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductOutboxLagHigh
  expr: max by (svc) (iot_mq_outbox_lag_seconds{svc="product"}) > 60
  for: 5m
  labels:
    severity: warning
    service: product
  annotations:
    summary: "product outbox 发布延迟过高"
    runbook_url: "docs/ops/runbooks/product/iot-product-outbox-lag-high.md"
```

## 2. 含义

- `mq_outbox` 中最老的未发布、未隔离记录等待超过 60 秒，持续 5 分钟。指标只由 relay 的 leader 上报，非 leader 置 0，因此用 `max` 聚合。
- product 的事件经 outbox 与业务同事务写入：`dom.product.product.changed`（下游缓存失效）、`product.deleted`、`tsl.published`（data 建表加列）与 `audit.product.*`。目标 P99 < 5 秒（设计 §13）。
- 常见原因：NATS 不可用或 product 与 NATS 断连；DOMAIN / AUDIT 流不存在或已满；NATS 授权缺少发布权限（`PRODUCT_PERMISSIONS`）；relay 没有 leader（`iot_leader` bucket 不可用）。
- 盲区：所有副本都不是 leader 时都上报 0，本告警不会触发；以 `iot_leader_is_leader` 与 `iot_mq_outbox_pending_records` 判断。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 产品配置、物模型与 Topic 类的变更在下游延迟生效（下游 TTL 5 分钟兜底）；审计延迟落库 | `iot_mq_outbox_pending_records{svc="product"}` |
| 设备 | 新发布的物模型属性在 data 中延迟建列；data-writer 遇到缺列时经 `ResolveStorageSchema` 自行补 DDL | — |
| 数据 | 不丢失：事件已随业务事务提交到 `mq_outbox`，恢复后按序补发 | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"product 与 NATS 是否连通"}
  B -->|否| C["恢复 NATS 或网络<br/>relay 退避后自动补发"]
  B -->|是| D{"relay 日志中的发布错误"}
  D -->|"stream 不存在"| E["iotctl nats init 补建流"]
  D -->|"权限拒绝"| F["核对 PRODUCT_PERMISSIONS"]
  D -->|"无错误"| G{"是否有 leader"}
  G -->|否| H["检查 iot_leader bucket"]
  G -->|是| I["检查数据库与 relay 吞吐"]
```

1. **确认范围**：

   ```promql
   max by (svc) (iot_mq_outbox_lag_seconds{svc="product"})
   max by (svc) (iot_mq_outbox_pending_records{svc="product"})
   sum by (result) (rate(iot_mq_outbox_relayed_total{svc="product"}[5m]))
   sum by (election) (iot_leader_is_leader{election="outbox.product"})
   min by (instance) (iot_mq_connected{service="product"})
   ```

2. **日志**：

   ```logql
   {service_name="product"} |= "outbox 记录发布失败"
   {service_name="product"} | level=~"WARN|ERROR" |~ "(?i)nats|leader|permission"
   ```

3. **流、leader bucket 与授权**（本地）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box nats stream report
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box nats kv status iot_leader
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env logs nats | grep "user:product" | grep -i violation
   ```

## 6. 处置

### 6.1 缓解

- NATS 故障：恢复 NATS；relay 退避重试（最长 30 秒），恢复后自动补发。
- 流缺失：执行 `iotctl nats init`（本地为 `make up` 的 `nats-init`）。
- 权限拒绝：核对 `deploy/nats/nats-server.conf` 的 `PRODUCT_PERMISSIONS`（`dom.product.>`、`audit.product.>`、JetStream API、`$KV.iot_leader.outbox.product`）与 messaging-nats §13。
- AUDIT 已满：先恢复 iam 的审计消费（[IotIamAuditConsumerLagHigh](../iam/iot-iam-audit-consumer-lag-high.md)），不要清空流。

### 6.2 修复

- 按根因修复后确认 `iot_mq_outbox_lag_seconds` 回落到秒级、`pending_records` 清空。

### 6.3 回滚

- 由发布或 NATS 授权变更引起时回滚对应变更；outbox 记录保留在库中，回滚后继续发布。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | product 服务负责人 | 1 小时内未缓解 | 接到通知后 30 分钟内响应 |
| 3 | 架构组 | NATS 集群级故障 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 关闭告警前确认积压清空并持续观察 30 分钟。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) §10、§13
- [NATS 规范](../../../standards/messaging-nats.md) §13（授权）
- 关联告警：[IotProductOutboxQuarantined](iot-product-outbox-quarantined.md)
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
