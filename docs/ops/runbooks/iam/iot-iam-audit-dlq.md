# Runbook：IotIamAuditDLQ

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamAuditDLQ`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 `mq-consumer-iam-audit`） |
| 严重级别 | critical |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组；操作者租户非法时转安全值班 |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）审计消费面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamAuditDLQ
  expr: sum by (reason) (increase(iot_mq_dlq_messages_total{consumer="iam-audit"}[5m])) > 0
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "审计消息进入 DLQ"
    description: "最近 5 分钟 iam-audit 有 {{ $value | humanize }} 条审计消息以原因 {{ $labels.reason }} 进入 dlq.iam.iam-audit；操作者租户非法按安全事件处置，不重放"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-audit-dlq.md"
```

## 2. 含义

- 触发条件：`iam-audit` 消费者把消息转入 `dlq.iam.iam-audit`（`pkg/mq` 在注册消费者时把两种 `reason` 预先输出为 0，第一条死信也能被 `increase()` 捕获）。进入 DLQ 的条数以 `iot_mq_dlq_messages_total` 为准（`iot_iam_audit_records_total{result="rejected"}` 按处理次数计，重投时可能重复计数）。
- `reason` 标签：
  - `permanent`：iam 拒绝了这条记录（不重试）。原因见 iam 日志：消息无法解码；主题不是 `audit.{svc}.{entity}.{action}` 或 `source` 与主题不符（可能冒充其他服务）；记录 ID 不是 UUIDv7、与 `ce-id` 不符或与发生时间相差超过 1 天；`tenant_id` 缺失或与 `ce-tenant` 不一致；**操作者租户既不是记录租户也不是平台租户**；列值越界；发生时间不在接收窗口 `[now − 30 天, now + 5 分钟]` 内；数据库拒绝（CHECK 约束，含对应月份分区不存在）。
  - `max_deliver`：暂时性错误（数据库不可用等）重投 5 次仍失败，或最后一次处理时进程退出、超时。DLQ 写入曾经中断时，被拒绝的记录也会记为这一类，须按原序号在日志“未确认转入 DLQ”的 `reason` 与 `cause` 中核对原始原因。
- 阈值依据：审计记录是合规证据，任何一条进入 DLQ 都需要处置（MQ-61、设计 §13）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 该条审计暂时查不到 | DLQ 消息头 `ce-tenant` |
| 设备 | 无 | — |
| 数据 | 消息保留在 DLQ 流（Limits，14 天），超过 14 天未处置将被丢弃，审计永久缺失 | `nats stream info DLQ` |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟内完成分类（重放 / 安全事件）；重放在 DLQ 保留期内完成 | 值班电话 / IM，同时通知服务负责人 |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["读取 DLQ 消息头与 iam 日志<br/>确定拒绝原因"]
  B --> C{"操作者租户非法<br/>或 source 与主题不符"}
  C -->|是| D["按安全事件处置<br/>不重放"]
  C -->|否| E{"暂时性错误耗尽重投"}
  E -->|是| F["确认依赖已恢复"]
  E -->|否| G{"分区缺失或超出接收窗口"}
  G -->|是| H["补建分区或确认无法补录"]
  G -->|否| I["修复生产方或 iam 校验缺陷"]
  F --> J["经 data-api 重放"]
  H --> J
  I --> J
  J --> K["确认落库且未再次进入 DLQ"]
```

1. **确认数量与原因**：

   ```promql
   sum by (reason) (increase(iot_mq_dlq_messages_total{svc="iam", consumer="iam-audit"}[1h]))
   sum by (result) (increase(iot_iam_audit_records_total[1h]))
   ```

2. **读取 iam 日志**（Loki）中的拒绝原因：`pkg/mq` 在转入 DLQ 时记录一条 ERROR 日志，`error` 字段是 iam 给出的具体原因：

   ```logql
   {service_name="iam"} | consumer="iam-audit" |= "消息已转入 DLQ"
   ```

3. **查看 DLQ 消息**（本地经 nats-box；消息体是 protobuf，重点看头部）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats stream view DLQ --subject dlq.iam.iam-audit
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env run --rm nats-box \
     nats stream get DLQ <序号>
   ```

   头部含 `Iot-Dlq-Reason`、`Iot-Dlq-Subject`（原 subject，可看出生产方服务）、`Iot-Dlq-Sequence`、`Iot-Dlq-Time`，以及原始的 `ce-id`、`ce-source`、`ce-tenant`、`traceparent`。用 `traceparent` 在 Tempo 中找到生产方的调用链。

4. **分区检查**（拒绝原因为 CHECK 约束 / 分区不存在时）：本地以 `iam_ro` 只读账号连接，查询已建的月分区（`audit_log_pYYYYMM`）：

   ```bash
   docker compose --project-directory deploy/compose --env-file deploy/compose/.env exec postgres sh -c \
     'PGPASSWORD="$IOT_PG_RO_PASSWORD" psql -h 127.0.0.1 -U iam_ro -d iot_iam'
   ```

   ```sql
   SELECT inhrelid::regclass AS partition FROM pg_inherits WHERE inhparent = 'audit_log'::regclass ORDER BY 1;
   ```

## 6. 处置

### 6.1 缓解

- **操作者租户非法**（`actor_tenant_id` 既不是记录租户也不是平台租户）或 **`source` 与主题不符**：这是伪造或篡改审计的信号（设计 §14 STRIDE T）。按安全事件处置：通知安全值班，保留 DLQ 消息作为证据（记录序号、头部、`traceparent`），定位发布方服务并检查其是否被攻破、NATS 授权是否被绕过。**不重放。**
- **暂时性错误耗尽重投**（`max_deliver`）：确认 PostgreSQL 等依赖已恢复后重放。
- **分区缺失**：先按 [IotIamPartitionShortage](iot-iam-partition-shortage.md) 补建分区。注意：分区维护只预建未来月份，不会补建早于最早已建分区的月份；记录发生时间早于最早已建分区（已超出保留期被删除）时重放会再次被拒，此时确认该记录已超出保留期、无需补录，在处置记录中登记后丢弃。
- **超出接收窗口**：发生时间早于 30 天的记录不能落库（`audit.max_age` 30 天覆盖 DLQ 的 14 天保留期，正常重放不会触发）；晚于 5 分钟说明生产方时钟漂移，修复时钟后由生产方重新产生。
- **生产方缺陷 / iam 校验缺陷**：修复后重放。

### 6.2 修复（重放）

- DLQ 的查看、重放与丢弃由 data-api 提供（MQ-59），每次操作都写审计。重放把原消息发布回原 subject：`ce-id` 不变（消费端幂等仍生效），`Nats-Msg-Id` 改为 `<mid>-r<n>`，附加 `Iot-Replay` 头（MQ-60）。重放消息照常经过 iam 的全部校验。
- 重放前确认：根因已修复；记录发生时间在 30 天内；对应月份的分区存在。
- 不要用 nats CLI 直接把消息发布回 `audit.>`：绕过了重放审计，且 iotctl 身份不应承担业务发布。data-api 不可用时，记录 DLQ 序号并保留消息，在 14 天保留期内完成重放；临近到期仍无法重放时升级到服务负责人。
- 重放后确认：

  ```promql
  sum by (result) (increase(iot_iam_audit_records_total[15m]))
  sum(increase(iot_mq_dlq_messages_total{svc="iam", consumer="iam-audit"}[15m]))
  ```

  再以 `GetAuditLog`（`GET /api/v1/auditLogs/{ce-id}`）在记录租户中查到该条审计。

### 6.3 回滚

- iam 校验缺陷导致误拒时回滚应用版本，再重放 DLQ 中的消息。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 5 分钟内确认 |
| 2 | iam 服务负责人 | 30 分钟内无法分类，或需要修复代码 | 接到通知后 15 分钟内响应 |
| 3 | 安全值班 | 操作者租户非法或 `source` 与主题不符 | 立即通知 |
| 4 | 仓库所有者 | 确认审计被伪造，或审计将超出 DLQ 保留期而丢失 | 立即通知；同时按安全策略处理 |

## 8. 事后

- 确认 DLQ 中 `dlq.iam.iam-audit` 的每条消息都已重放或登记为安全事件 / 超出保留期。
- 记录重放的序号、执行人与时间。
- critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.7（审计落库）、§13（失败模式）、§14（已知缺口：data-api 重放权限）
- [NATS 规范](../../../standards/messaging-nats.md) §11（DLQ 与重放）、§13（授权）
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
- [安全策略](../../../../SECURITY.md)
