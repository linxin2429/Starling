# Runbook：IotProductClientRevisionRegression

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProductClientRevisionRegression`（与 `deploy/observability/prometheus/rules/product.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/product`（指标由使用产品缓存的下游服务经 `pkg/productclient` 注册：device、connector、processor、command、data） |
| 严重级别 | warning |
| 负责人 | product 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 产品与物模型 product」（UID `iot-product`）「下游产品缓存（pkg/productclient）」分组 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-07 随 0055 编写） |

## 1. 告警定义

```yaml
- alert: IotProductClientRevisionRegression
  expr: sum by (job) (increase(iot_productclient_revision_regressions_total[10m])) > 0
  labels:
    severity: warning
    service: product
  annotations:
    summary: "下游产品缓存遇到权威 revision 回退"
    runbook_url: "docs/ops/runbooks/product/iot-product-client-revision-regression.md"
```

`job` 为下游服务的抓取任务；P1 中尚无接入 `productclient` 的下游服务，本告警在 device 接入后生效。

## 2. 含义

- 下游缓存按产品记录已观测的最大 `revision`（来自 `dom.product.product.changed` 广播与回源结果）。回源结果小于回源开始时的已观测值、重新回源仍如此时，`productclient` 以权威结果为准、重置该键的已观测值并计数（第 6.3 节、D11），使缓存自愈而不是持续 `UNAVAILABLE`。
- 计数增加说明权威库的 `revision` 比下游见过的小：异步复制下主库切换丢失了 relay 已发出事件的事务；对 `iot_product` 做了 PITR 恢复；或有人伪造了带超大 `revision` 的 `product.changed`（`dom.product.>` 只授予 product 发布，data-api 的重放授权拒绝该 subject）。
- 内部接口只读主库，只读副本的延迟不会触发本告警。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 主库切换或 PITR 时，丢失的写操作（产品配置、物模型发布、Topic 类）需要用户重做；这些操作的事件可能已被下游处理 | 对照审计与 `mq_outbox` |
| 设备 | 缓存已自愈；短时间内可能按丢失前的配置处理过消息 | — |
| 数据 | data 可能已按丢失的 `tsl.published` 建过列（DDL 幂等、只增不删，不影响写入） | data 的 DDL 审计 |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"product 库是否刚发生主库切换或 PITR"}
  B -->|是| C["按切换时间核对丢失的写操作"]
  B -->|否| D{"NATS 中是否有非 product 用户发布 dom.product.*"}
  D -->|是| E["按伪造事件处置：核对 NATS 授权"]
  D -->|否| F["排查 product 的 revision 递增逻辑与最近发布"]
```

1. **范围**：

   ```promql
   sum by (job) (increase(iot_productclient_revision_regressions_total[1h]))
   sum by (job, result) (rate(iot_productclient_broadcast_messages_total[5m]))
   ```

2. **数据库事件**：核对 PostgreSQL 的主库切换、PITR 记录与时间点。
3. **NATS 授权与发布来源**：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env logs nats | grep -i "dom.product"
   ```

   本地除不受限的运维用户 `iotctl` 外，只有 product 用户可以发布 `dom.product.>`（`PRODUCT_PERMISSIONS` 放行，共用口令的 `SERVICE_PERMISSIONS` 禁止，见 local-environment.md 第 6.3 节）；日志中其他用户的 `dom.product.*` 权限违规说明有服务尝试伪造。

## 6. 处置

### 6.1 缓解

- 主库切换或 PITR：缓存已按权威结果自愈，无需操作下游；按切换时间点导出审计，通知受影响租户重做丢失的写操作。
- 伪造事件：定位发布者，收紧其 NATS 授权并轮换口令；伪造的超大 `revision` 已被权威结果纠正。

### 6.2 修复

- 生产环境 NATS 授权按 messaging-nats §13 做最小授权，`dom.product.>` 只授予 product。

### 6.3 回滚

- 不适用。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | product 服务负责人 | 原因不是已知的切换或恢复 | 接到通知后 30 分钟内响应 |
| 3 | 安全值班 | 确认伪造事件 | 立即通知 |

## 8. 事后

- 主库切换导致的数据丢失按数据事件复盘。

## 9. 相关链接

- 服务设计文档：[product 设计](../../../design/product.md) D11、§6.3、§13（权威库 revision 回退）
- ADR-0033；[NATS 规范](../../../standards/messaging-nats.md) MQ-19、§13
- 告警规则文件：`deploy/observability/prometheus/rules/product.rules.yaml`
