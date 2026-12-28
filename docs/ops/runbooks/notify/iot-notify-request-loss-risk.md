# Runbook · IotNotifyRequestLossRisk

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotNotifyRequestLossRisk` |
| 所属服务 | `notify`，notify-api 与 notify-egress |
| 严重级别 | critical |
| 负责人 | 通知服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 通知与站内信 notify](http://127.0.0.1:3000/d/iot-notify)，UID `iot-notify` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotNotifyRequestLossRisk
  expr: |
    sum by (consumer,reason) (increase(iot_mq_dlq_messages_total{consumer=~"notify-.+"}[5m])) > 0
    or max(iot_mq_outbox_dead_records{svc=~"notify|notify-api"}) > 0
    or (
      iot_mq_stream_buffer_seconds{stream="NOTIFY"} < 600
      and on () (delta(stream:iot_mq_stored_bytes:max{stream_name="NOTIFY"}[2m]) > 0)
    )
    or sum by (source) (increase(iot_notify_requests_total{result="quarantined"}[5m])) > 0
  labels:
    severity: critical
    service: notify
  annotations:
    summary: "通知请求交接存在丢失风险"
    description: "新增死信、隔离数量或持续增长的 NOTIFY 剩余秒数为 {{ $value | humanize }}，请先停止新增来源动作。"
    runbook_url: "docs/ops/runbooks/notify/iot-notify-request-loss-risk.md"
```

## 2. 含义

通知请求交接存在丢失风险。初始阈值来自[领域设计](../../../design/notify.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

rule 或 alarm 可能已承诺通知动作，notify 尚未接管或不能发布终态。总线去重期内同号重发也可能收不到新工作。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先看控制面接管和出站许可，再看物理尝试、报告与可验证回证。未知项单列，不通过重复发送探测。

```promql
stream_consumer:iot_mq_backlog_messages:max{stream_name="NOTIFY"}
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"notify(-api|-egress)?"} | level=~"WARN|ERROR"
```

## 6. 处置

先停新增通知意图，保留接管与对账循环。按 notification_id 核查来源 outbox、PubAck、notify-send、隔离原因和 GetNotificationResult。优先恢复原接管路径，禁用任意死信重发和新建请求键。

由值班人申请，通知负责人和独立审批人核准 DisableNotificationRoute 或 DisableChannel。紧急时在出口撤权，保留接管、报告和查询。恢复须核对批准修订、原许可与未知项，再分渠道开放。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至通知服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

旧请求均有接管和处置证据，隔离与新死信消退。字节及时间余量覆盖维护窗口，受控目标确认无重复后逐批恢复。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/notify.md) · [实际规则](../../../../deploy/observability/prometheus/rules/notify.rules.yaml)
