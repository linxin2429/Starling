# Runbook：IotIamAuditConsumerLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamAuditConsumerLagHigh`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 `mq-consumer-iam-audit`） |
| 严重级别 | warning |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）审计消费面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamAuditConsumerLagHigh
  expr: |
    max by (stream, consumer) (iot_mq_consumer_pending_messages{stream="AUDIT", consumer="iam-audit"}) > 1000
    and max by (stream, consumer) (delta(iot_mq_consumer_pending_messages{stream="AUDIT", consumer="iam-audit"}[10m])) > 0
  for: 10m
  labels:
    severity: warning
    service: iam
  annotations:
    summary: "iam 审计消费积压持续增长"
    description: "{{ $labels.stream }} 的 consumer {{ $labels.consumer }} 积压 {{ $value }} 条且仍在增长，已持续 10 分钟"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-audit-consumer-lag-high.md"
```

## 2. 含义

- 触发条件：`iam-audit` 在 AUDIT 流上的未投递消息超过 1000 条且 10 分钟内仍在增长，持续 10 分钟（各副本上报同一 durable 的相同值，用 `max` 聚合）。
- 阈值依据：审计平均 5 条/秒、峰值 200 条/秒，消费者按 64 条一批、4 路并发落库（设计 §12）；正常情况下积压应在秒级消化。
- 常见原因：PostgreSQL 写入变慢或不可用（暂时性错误退避重投）；iam 副本全部未就绪或消费者未运行；审计洪泛（某服务异常大量写审计）；`MaxAckPending`（默认 1024）被大量慢消息占满。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 审计查询看不到最近的操作（落库延迟）；业务操作本身不受影响 | `ListAuditLogs` 最新记录时间 |
| 设备 | 无 | — |
| 数据 | 不丢失：AUDIT 是 WorkQueue 流，保留 7 天、满时拒绝新消息（`Discard: new`）；接近上限时生产方的审计发布会失败并在其 outbox 中积压 | `nats stream info AUDIT` |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 值班 IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"iam 是否就绪且有 ack"}
  B -->|否| C["恢复 iam 实例<br/>检查 /readyz 与 NATS 连接"]
  B -->|是| D{"处理结果是否大量 nak"}
  D -->|是| E["检查 PostgreSQL 与分区<br/>IotIamPartitionShortage"]
  D -->|否| F{"入流量是否突增"}
  F -->|是| G["定位审计洪泛的生产方"]
  F -->|否| H["检查 handler 耗时与并发配置"]
```

1. **确认范围**：

   ```promql
   max by (stream, consumer) (iot_mq_consumer_pending_messages{consumer="iam-audit"})
   max by (stream, consumer) (iot_mq_consumer_ack_pending_messages{consumer="iam-audit"})
   sum by (result) (rate(iot_mq_messages_handled_total{consumer="iam-audit"}[5m]))
   histogram_quantile(0.99, sum by (le) (rate(iot_mq_handler_duration_seconds_bucket{consumer="iam-audit"}[5m])))
   sum by (result) (rate(iot_iam_audit_records_total[5m]))
   max(iot_mq_connected{service="iam"})
   ```

2. **数据库**：

   ```promql
   sum by (result) (rate(iot_db_tx_total{service="iam"}[5m]))
   iot_db_pool_acquired_conns{service="iam"}
   ```

3. **日志定位**（Loki）：

   ```logql
   {service_name="iam"} | consumer="iam-audit" | level=~"WARN|ERROR"
   ```

4. **检查流与消费者**（本地经 nats-box，以 iotctl 身份连接）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats consumer info AUDIT iam-audit
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats stream subjects AUDIT
   ```

   `nats stream subjects AUDIT` 按 subject（`audit.{svc}.{entity}.{action}`）统计积压，可看出洪泛的生产方。

## 6. 处置

### 6.1 缓解

- iam 未运行或未就绪：恢复实例（`make up` 或重启部署）；消费者是 durable，恢复后从断点继续。
- PostgreSQL 慢或不可用：先处理数据库（[IotInfraPostgresDown](../infra/iot-infra-postgres-down.md)），消息会退避重投，不需要人工干预。
- 审计洪泛：定位生产方服务并限流或修复；不要清空 AUDIT 流（会丢失审计）。
- 容量不足：增加 iam 副本，或调大 `audit.consumer.concurrency` / `batch_size` 后滚动重启，确认数据库能承受。

### 6.2 修复

- 按根因修复；积压消化后确认 `iot_mq_consumer_pending_messages` 回到接近 0。

### 6.3 回滚

- iam 发布引起时回滚应用版本。消费端幂等（主键 `ON CONFLICT DO NOTHING`），回滚与重投不会产生重复审计。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 30 分钟内确认 |
| 2 | iam 服务负责人 | 4 小时内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | AUDIT 流接近存储上限，生产方开始发布失败 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 关闭告警前确认积压持续 30 分钟不再增长。
- 审计洪泛的生产方登记改进项。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.7（审计落库）、§12、§13
- [NATS 规范](../../../standards/messaging-nats.md) §3（AUDIT 流）、§11（DLQ 与重放）
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md)
