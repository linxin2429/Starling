# Runbook：IotApigwDelegationAuditFailing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotApigwDelegationAuditFailing`（与 `deploy/observability/prometheus/rules/apigw.rules.yaml` 的 `alert` 字段一致） |
| 所属服务 | `services/apigw`（部署单元：apigw） |
| 严重级别 | warning（`team: security`，路由到安全值班） |
| 负责人 | apigw 服务负责人、安全值班 |
| 值班组 | 安全值班组（本地投递到 Mailpit 的 `security-oncall@iot.local`） |
| 看板 | Grafana「IoT 平台 / API 网关 apigw」（UID `iot-apigw`）「代租户审计」「NATS 连接与消费积压」 |
| 关联 SLO | 无（这些请求返回 503） |
| 最后验证 | 未演练（2026-12-05 随 0044 编写；规则由 promtool 单测覆盖） |

## 1. 告警定义

```yaml
- alert: IotApigwDelegationAuditFailing
  expr: sum(increase(iot_apigw_delegation_audit_total{result="error"}[5m])) > 0
  labels:
    severity: warning
    service: apigw
    team: security
```

按服务汇总、不带 `instance`，同一实例上的其他 critical 不会经 Alertmanager 的抑制规则压掉这条安全告警。

## 2. 含义

- 触发条件：平台管理员（padm）带 `X-Tenant-Id` 代租户调用后端不审计的方法（`AuthRule.audit = false`，主要是读操作）时，apigw 在写回响应前同步发布一条 `audit.apigw.delegation.access` 审计并等待 PubAck（ADR-0032）；发布失败时丢弃后端响应、返回 503。
- 审计是代租户访问的前提：发布失败时宁可拒绝请求，也不让跨租户读取无记录。
- 常见原因：NATS 不可用或 apigw 未连接；AUDIT stream 不可用或已满；apigw 的 NATS 授权缺少 `audit.apigw.>`；发布超时（`nats.publish_timeout` 与请求剩余时间的较小者）。

## 3. 影响

| 维度 | 影响 | 判断方法 |
|---|---|---|
| 租户 | 平台管理员的代租户读操作返回 503；租户自身的请求不受影响 | 访问日志 `home_tenant_id` 非空且 `status = 503` |
| 设备 | 无 | — |
| 数据 | 后端已执行的读操作没有返回给客户端；没有缺失的审计（失败即拒绝） | — |
| 外部系统 | 无 | — |

## 4. 严重级别与响应时限

| 级别 | 确认时限 | 缓解目标 | 通知方式 |
|---|---|---|---|
| warning | 30 分钟 | 4 小时 | 安全值班 IM |

## 5. 排查步骤

```mermaid
flowchart TD
  A["收到告警"] --> B{"apigw 与 NATS 已连接吗"}
  B -->|否| C["恢复 NATS 或检查 apigw 凭据"]
  B -->|是| D{"AUDIT stream 正常吗"}
  D -->|否| E["按 NATS 存储告警处置"]
  D -->|是| F["检查 NATS 授权与发布超时"]
```

1. **指标**：

   ```promql
   sum by (result) (increase(iot_apigw_delegation_audit_total[15m]))
   min by (instance) (iot_mq_connected{service="apigw"})
   sum by (stream, kind) (increase(iot_mq_publish_errors_total{service="apigw"}[15m]))
   ```

2. **日志**（Loki）：

   ```logql
   {service_name="apigw"} |= "代租户审计发布失败"
   ```

3. **NATS**（本地）：

   ```bash
   C="docker compose --project-directory deploy/compose --env-file deploy/compose/.env"
   $C run --rm nats-box nats stream info AUDIT
   $C logs --no-log-prefix nats | grep -E '(Publish|Subscription) Violation' | grep 'user:apigw' | grep -v 'NATS CLI' | tail
   ```

## 6. 处置

### 6.1 缓解

- NATS 不可用：恢复 NATS；apigw 自动重连，无需重启。
- AUDIT stream 写满：按 [IotInfraNatsJetstreamStorageHigh](../infra/iot-infra-nats-jetstream-storage-high.md) 处置，并检查 iam-audit 消费是否积压（[IotIamAuditConsumerLagHigh](../iam/iot-iam-audit-consumer-lag-high.md)）。
- 授权缺项：`APIGW_PERMISSIONS` 必须包含 `audit.apigw.>` 发布。
- 不要关闭代租户审计以恢复可用性；紧急的代租户操作可等 NATS 恢复后重试。

### 6.2 修复

- 配置问题按正常流程修复。

### 6.3 回滚

- 由发布引起时回滚 apigw。

## 7. 升级路径

| 阶段 | 对象 | 触发条件 | 时限 |
|---|---|---|---|
| 1 | 安全值班 | 告警触发 | 30 分钟内确认 |
| 2 | 平台基础设施组 | NATS 故障 | 接到通知后 1 小时内响应 |

## 8. 事后

- 确认审计发布恢复；在平台租户审计中抽查恢复后的代租户访问记录（`source = apigw`）。

## 9. 相关链接

- 服务设计文档：[apigw 设计](../../../design/apigw.md) §5.4（代租户）、§9（审计发布）
- [ADR-0032](../../../adr/0032-apigw-delegation-read-audit.md)、[padm 操作每周复核](../iam/platform-admin-review.md)
- 告警规则文件：`deploy/observability/prometheus/rules/apigw.rules.yaml`
