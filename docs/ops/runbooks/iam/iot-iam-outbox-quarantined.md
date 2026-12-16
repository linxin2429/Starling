# Runbook：IotIamOutboxQuarantined

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotIamOutboxQuarantined`（与 `deploy/observability/prometheus/rules/iam.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/iam`（部署单元：iam，后台组件 outbox relay，leader 键 `outbox.iam`） |
| 严重级别 | critical |
| 负责人 | iam 服务负责人 |
| 值班组 | 平台值班组（本地开发环境不设值班，由使用者处理） |
| 看板 | Grafana「IoT 平台 / 身份与访问 iam」（UID `iot-iam`）outbox 面板 |
| 关联 SLO | 无 |
| 最后验证 | 未演练（2026-11-30 随 0035 编写） |

## 1. 告警定义

```yaml
- alert: IotIamOutboxQuarantined
  expr: max by (svc) (iot_mq_outbox_dead_records{svc="iam"}) > 0
  labels:
    severity: critical
    service: iam
  annotations:
    summary: "iam outbox 有被隔离的记录"
    description: "有 {{ $value }} 条 outbox 记录因无法发布被隔离（dead_at），对应事件不会自动送达"
    runbook_url: "docs/ops/runbooks/iam/iot-iam-outbox-quarantined.md"
```

## 2. 含义

- 触发条件：`mq_outbox` 中存在 `dead_at` 非空、尚未发布的记录。指标由 relay leader 上报，非 leader 置 0。
- 隔离条件（`pkg/mq/outbox`）：发布遇到永久错误——事件不合法（`mq.ErrInvalidEvent`）、记录损坏、超过 NATS `max_payload`、超过 stream 单条消息上限；或配置了 `outbox.max_attempts` 且累计失败达到该次数（iam 默认不配置，只因永久错误隔离）。
- 隔离的记录不再自动重试，后续记录照常发布，因此本告警不会伴随积压告警。
- 常见原因：iam 代码缺陷产生了不合法的事件；审计前后值过大导致消息超过上限；NATS 的 `max_payload` 或 stream `max_msg_size` 被调小。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 被隔离的事件没有送达：可能是会话吊销（`dom.iam.token.revoked`）、权限变更、租户 / 应用变更或审计（`audit.iam.*`） | 隔离记录的 `subject` |
| 设备 | 无 | — |
| 数据 | 事件保留在库中，修复后可放回；审计缺失直到放回 | `mq_outbox.dead_at` |
| 外部系统 | 订阅方看到旧状态 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| critical | 5 分钟 | 30 分钟内完成影响评估与补偿 | 值班电话 / IM，同时通知服务负责人 |

本地开发环境不承诺响应时限。

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B["按授权租户查询隔离记录与脱敏日志"]
  B --> C{"是否吊销或权限类事件"}
  C -->|是| D["先补偿安全影响<br/>重新下线会话或刷新权限"]
  C -->|否| E["评估业务影响"]
  D --> F{"根因能否修复"}
  E --> F
  F -->|是| G["修复后放回发布队列"]
  F -->|否| H["保留原行并升级给负责人评估补偿"]
```

1. **确认数量**：

   ```promql
   max by (svc) (iot_mq_outbox_dead_records{svc="iam"})
   sum by (result) (increase(iot_mq_outbox_relayed_total{svc="iam"}[1h]))
   ```

2. **日志定位**（Loki）：relay 在隔离时记录 ERROR 日志，含记录 ID、subject、累计次数与错误：

   ```logql
   {service_name="iam"} |= "outbox 记录无法发布，已隔离"
   ```

3. 用 `iam_ro` 只读账号连接 `iot_iam`，在 psql 中通过 `-v tenant_id="$tenant_id"` 传入获授权的租户。`mq_outbox` 不启用 RLS，按租户限定查询，结合记录 ID 在受控环境核对脱敏日志。

   ```sql
   SELECT id, subject, attempts, created_at, dead_at, octet_length(payload) AS bytes
   FROM mq_outbox
   WHERE tenant_id = :'tenant_id'::uuid AND published_at IS NULL AND dead_at IS NOT NULL
   ORDER BY dead_at, id LIMIT 100;
   ```

## 6. 处置

### 6.1 缓解

- 先补偿安全影响：
  - `dom.iam.token.revoked`：吊销没有送达 apigw，对应会话的访问令牌在有效期内（最长 15 分钟）仍可用。确认后由管理员对相关用户再执行一次 `ForceLogoutUser`（会产生新的事件），或等待令牌自然过期并评估风险。
  - `dom.iam.permission.changed` / `dom.iam.app.changed`：各服务的权限缓存（5 分钟）与 apigw 的 AK 缓存（60 秒）到期后会重新获取，影响有界；如需立即生效，对该租户再做一次无害的权限变更。
  - `audit.iam.*`：审计暂缺，放回后补齐。

### 6.2 修复

1. 修复根因并确认发布链路可用。按 [iotctl 手册第 14 节](../../iotctl.md#14-恢复已隔离的-outbox-事件) 配置 `iam_app` 到 `iot_iam` 的专用连接和口令文件。作业系统提供已审批的租户、事件 ID 和操作人。先运行预览。

   ```bash
   iotctl outbox requeue --service iam --tenant-id "$tenant_id" --id "$mid"
   ```

2. 确认 `matched`、事件 ID 和隔离时间属于此次处置范围，再执行并留存 JSON。`requeued` 只表示放回数量。

   ```bash
   iotctl outbox requeue --service iam --tenant-id "$tenant_id" --id "$mid" --execute --operator "$operator"
   ```

3. 核对目标事件的 `published_at`、`iot_mq_outbox_dead_records`、`iot_mq_outbox_relayed_total` 和消费端按原 mid 处理的结果。记录仍隔离或事件无效时保留原行，升级给服务负责人评估补偿。禁止手工更新或删除隔离记录。

### 6.3 回滚

- iam 发布引入的缺陷：回滚应用版本后放回记录。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 值班工程师 | 告警触发 | 5 分钟内确认 |
| 2 | iam 服务负责人 | 需要修复代码或评估事件补偿 | 接到通知后 15 分钟内响应 |
| 3 | 架构组 | 涉及 NATS 上限调整或跨服务契约 | 接到通知后 30 分钟内响应 |
| 4 | 仓库所有者 | 吊销事件丢失造成安全影响 | 立即通知 |

## 8. 事后

- 记录放回的事件 ID、操作人、时间、审批单和补偿结果。
- 为导致隔离的缺陷补回归测试。
- critical 事件在 5 个工作日内完成复盘。

## 9. 相关链接

- 服务设计文档：[iam 设计](../../../design/iam.md) §6.3、§13
- [NATS 规范](../../../standards/messaging-nats.md)（outbox、MQ-40～MQ-42）
- 关联告警：[IotIamOutboxLagHigh](iot-iam-outbox-lag-high.md)
- 告警规则文件：`deploy/observability/prometheus/rules/iam.rules.yaml`
