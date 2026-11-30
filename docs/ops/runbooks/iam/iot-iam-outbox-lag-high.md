# Runbook：IotIamOutboxLagHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamOutboxLagHigh`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 outbox relay，leader 键 `outbox.iam`） |
| 严重级别 | critical |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）outbox 面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamOutboxLagHigh
  expr: max by (svc) (iot_mq_outbox_lag_seconds{svc="iam"}) > 60
  for: 5m
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam outbox 发布延迟过高"
    description: "最老未发布 outbox 记录已等待 {{ $value | humanizeDuration }}，已持续 5 分钟；吊销、权限变更与审计事件延迟传播"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-outbox-lag-high.md"
```

## 2. 含义

- 触发条件：`mq_outbox` 中最老的未发布、未隔离记录等待超过 60 秒，持续 5 分钟。指标只由 outbox relay 的 leader 上报，非 leader 置 0，因此用 `max` 聚合。
- 阈值依据：吊销、权限变更与租户事件经 outbox 最终一致，目标 P99 < 5 秒（设计 §13）；60 秒说明发布已基本停滞（MQ-73）。
- 常见原因：NATS 不可用或 iam 与 NATS 断连；DOMAIN / AUDIT 流不存在或已满（AUDIT 为 `Discard: new`，消费积压时拒绝新消息）；NATS 授权收紧后 iam 缺少发布权限；relay 没有 leader（leader 租约 bucket `iot_leader` 不可用）；数据库慢导致拉取变慢。
- 盲区：如果所有副本都不是 leader（例如 `iot_leader` bucket 丢失），所有实例都上报 0，本告警不会触发；此时以 `iot_leader_is_leader` 与 `iot_mq_outbox_pending_records` 判断。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 会话吊销、用户禁用、权限变更、应用变更在 apigw 与各服务延迟生效：已签发的访问令牌在吊销事件到达前仍可用（最长 15 分钟有效期）；租户停用延迟传播 | `iot_mq_outbox_pending_records{svc="iam"}` |
| 设备 | 无 | — |
| 数据 | 不丢失：事件已随业务事务提交到 `mq_outbox`，恢复后按序补发；审计落库同样延迟 | — |
| 外部系统 | 依赖 `dom.iam.*` 事件的服务看到旧状态 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟 | 值班电话 / IM，同时通知服务负责人 |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"iam 与 NATS 是否连通"}
  B -->|否| C["恢复 NATS 或网络<br/>relay 退避后自动补发"]
  B -->|是| D{"relay 日志中的发布错误"}
  D -->|"stream 不存在"| E["iotctl nats init 补建流"]
  D -->|"权限拒绝"| F["核对 NATS 授权"]
  D -->|"流已满"| G["处理 AUDIT 消费积压"]
  D -->|"无错误"| H{"是否有 leader"}
  H -->|否| I["检查 iot_leader bucket"]
  H -->|是| J["检查数据库与 relay 吞吐"]
```

1. **确认范围**：

   ```promql
   max by (svc) (iot_mq_outbox_lag_seconds{svc="iam"})
   max by (svc) (iot_mq_outbox_pending_records{svc="iam"})
   sum by (result) (rate(iot_mq_outbox_relayed_total{svc="iam"}[5m]))
   sum by (election) (iot_leader_is_leader{service="iam"})
   min by (instance) (iot_mq_connected{service="iam"})
   ```

2. **日志定位**（Loki）：

   ```logql
   {service_name="iam"} |= "outbox 记录发布失败"
   {service_name="iam"} | level=~"WARN|ERROR" |~ "(?i)nats|leader|permission"
   ```

3. **检查流与 leader bucket**（本地；`iotctl nats status` 只校验 DOMAIN、AUDIT、DLQ 与 `iot_leader`，不一致时非零退出）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats stream report
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats kv status iot_leader
   IOT_IOTCTL_NATS__PASSWORD="<IOT_NATS_IOTCTL_PASSWORD 的值>" bin/iotctl -c configs/iotctl/dev.yaml nats status
   ```

   `sum by (election) (iot_leader_is_leader)` 中 `outbox.iam` 应恰好为 1；为 0 表示没有 relay 在发布。

## 6. 处置

### 6.1 缓解

- NATS 故障：按 NATS 相关 infra runbook 恢复；relay 退避重试（最长 30 秒），恢复后自动补发，不需要人工干预。
- 流缺失：执行 `iotctl nats init`（幂等，按 `pkg/mq` 的定义创建 DOMAIN、AUDIT、DLQ 与 `iot_leader`），本地为 `make up`（`nats-init` 一次性服务）。
- AUDIT 已满：按 [IotIamAuditConsumerLagHigh](iot-iam-audit-consumer-lag-high.md) 先恢复审计消费；不要清空流。
- 权限拒绝：核对 `deploy/nats/nats-server.conf` 中 iam 用户的授权（`dom.iam.>`、`audit.iam.>`、JetStream API、`$KV.iot_leader.<用途>.iam`），与 [NATS 规范](../../../standards/messaging-nats.md) §13 一致。
- 吊销必须立即生效而 outbox 无法尽快恢复时：评估在 apigw 侧临时缩短令牌缓存或下线受影响会话；iam 不提供绕过 outbox 的发布通道。

### 6.2 修复

- 按根因修复后确认 `iot_mq_outbox_lag_seconds` 回落到秒级、`pending_records` 清空。

### 6.3 回滚

- 若由发布或 NATS 授权变更引起，回滚对应变更；outbox 记录保留在库中，回滚后继续发布。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 5 分钟内确认 |
| 2 | iam 服务负责人 | 15 分钟内未缓解 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | 30 分钟内未缓解，或 NATS 集群级故障 | 接到通知后 30 分钟内响应 |
| 4 | 仓库所有者 | 吊销长时间无法传播（安全影响） | 立即通知 |

## 8. 事后

- 关闭告警前确认积压清空并持续观察 30 分钟。
- critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.3（吊销传播）、§13（失败模式）、§18（发布顺序）
- [NATS 规范](../../../standards/messaging-nats.md) §3（stream）、§13（授权）
- 关联告警：[IotIamOutboxQuarantined](iot-iam-outbox-quarantined.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
