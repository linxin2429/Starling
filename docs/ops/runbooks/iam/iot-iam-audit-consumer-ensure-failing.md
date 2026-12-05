# Runbook：IotIamAuditConsumerEnsureFailing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamAuditConsumerEnsureFailing`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 `mq-consumer-iam-audit`） |
| 严重级别 | critical |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）审计消费面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-12-06 随 0045 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotIamAuditConsumerEnsureFailing
  expr: sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer="iam-audit"}[2m])) > 0
  for: 5m
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam 审计消费者无法建立 durable"
    description: "{{ $labels.consumer }} 确保 durable 持续失败已超过 5 分钟（最近 2 分钟 {{ $value | humanize }} 次），审计消息不再落库"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-audit-consumer-ensure-failing.md"
```

## 2. 含义

- 触发条件：`iam-audit` 在开始拉取之前确保 durable（查询 AUDIT 流与 durable、创建或更新 durable）持续失败。`pkg/mq` 失败后按 1 秒起、上限 30 秒退避重试，每次失败计数一次并记 WARN 日志「确保 durable 失败，稍后重试」；进程不退出。
- 阈值依据：持续失败时每 30 秒内至少计数一次，2 分钟窗口内恒大于 0；`for: 5m` 排除只持续一两分钟的瞬时失败（例如 NATS 重启）。
- 为什么需要单独的告警：确保成功之前消费者不输出 `iot_mq_consumer_pending_messages`，[IotIamAuditConsumerLagHigh](iot-iam-audit-consumer-lag-high.md) 看不到积压；进程也不退出，实例存活类告警不会触发。
- 常见原因：
  - NATS 授权缺少 `iam-audit` 所需的 JetStream API（`$JS.API.CONSUMER.CREATE.AUDIT.iam-audit` 等），常见于收紧 `deploy/nats/nats-server.conf` 之后；
  - durable 已存在但配置与 iam 期望的不一致，更新被 JetStream 拒绝（例如手工修改过 `FilterSubjects`、`DeliverPolicy` 等不可变字段）；
  - JetStream 不可用、AUDIT 流所在节点异常或元数据领导者选举未完成。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 审计查询看不到新操作（落库停止）；业务操作本身不受影响 | `ListAuditLogs` 最新记录时间停止前进 |
| 设备 | 无 | — |
| 数据 | 消息留在 AUDIT 流中不丢失（WorkQueue 流，保留 7 天，满时拒绝新消息）；持续时间过长时生产方的审计发布失败并在各自 outbox 中积压 | `nats stream info AUDIT` |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 15 分钟 | 1 小时 | 值班电话 + IM |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["查看 WARN 日志中的失败原因"]
  B --> C{"错误类型"}
  C -->|"permissions violation"| D["核对 NATS 中 iam 用户的授权"]
  C -->|"consumer 配置不一致或更新被拒"| E["对比现有 durable 与 iam 期望的配置"]
  C -->|"JetStream 不可用或超时"| F["检查 NATS 集群与 AUDIT 流"]
```

1. **确认范围**：

   ```promql
   sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total{consumer="iam-audit"}[10m]))
   max(iot_mq_connected{service="iam"})
   ```

2. **日志定位**（Loki），错误详情在 `error` 字段：

   ```logql
   {service_name="iam"} |= "确保 durable 失败"
   ```

3. **检查 NATS 授权违规**：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env logs nats | grep -i "permissions violation" | grep iam
   ```

4. **检查 durable 与流**（本地经 nats-box，以 iotctl 身份连接）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats consumer info AUDIT iam-audit
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats stream info AUDIT
   ```

## 6. 处置

### 6.1 缓解

- 授权缺失：按 [NATS 规范](../../../standards/messaging-nats.md) §13 补齐 iam 用户的 JetStream API 授权，重新加载 NATS 配置；iam 会在下一次退避重试时自动恢复，不需要重启。
- durable 配置冲突：确认现有 durable 的差异来源。确为手工修改时，在 AUDIT 流仍保留消息的前提下删除该 durable（`nats consumer rm AUDIT iam-audit`），iam 会按代码中的配置重建；删除前确认没有其他副本正在依赖旧配置。
- JetStream 不可用：先恢复 NATS（见 infra runbook），iam 随后自动恢复。

### 6.2 修复

- 授权问题：把补齐的授权同步到 `deploy/nats/nats-server.conf` 与 messaging-nats §13 的登记表，避免下次部署回退。
- 配置冲突：查明修改来源并登记改进项；durable 配置只由服务代码定义。

### 6.3 回滚

- 由 iam 发布引起（例如新版本修改了 durable 配置）时回滚应用版本；消费端幂等（主键 `ON CONFLICT DO NOTHING`），恢复后积压的审计照常落库。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 15 分钟内确认 |
| 2 | iam 服务负责人 | 1 小时内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | AUDIT 流接近存储上限，生产方开始发布失败 | 接到通知后 30 分钟内响应 |

## 8. 事后

- 恢复后确认 `iot_mq_consumer_pending_messages{consumer="iam-audit"}` 出现并回落到接近 0，审计查询能看到告警期间的操作。
- 授权或配置变更引起的，登记到对应变更流程的检查清单。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.7（审计落库）、§15
- [NATS 规范](../../../standards/messaging-nats.md) §9（消费者）、§13（授权）
- 关联告警：[IotIamAuditConsumerLagHigh](iot-iam-audit-consumer-lag-high.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [可观测性规范](../../../standards/observability.md)
