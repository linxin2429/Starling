# Runbook · IotNotifyOutboxStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotNotifyOutboxStalled` |
| 所属服务 | `notify`，notify-api 与 notify-egress |
| 严重级别 | critical |
| 负责人 | 通知服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 通知与站内信 notify](http://127.0.0.1:3000/d/iot-notify)，UID `iot-notify` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotNotifyOutboxStalled
  expr: |
    max(iot_mq_outbox_lag_seconds{svc=~"notify|notify-api"}) > 60
  labels:
    severity: critical
    service: notify
  annotations:
    summary: "通知事务消息超过一分钟未发布"
    description: "通知最老未隔离 outbox 记录已等待 {{ $value | humanizeDuration }}，检查对应 relay 与 PubAck。"
    runbook_url: "docs/ops/runbooks/notify/iot-notify-outbox-stalled.md"
```

## 2. 含义

通知事务消息超过一分钟未发布。初始阈值来自[领域设计](../../../design/notify.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

接管回执、站内信和通知结果的数据库事实可能已生效，下游投递和审计可见性落后。队列为空不能证明事务已全部发布。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先看控制面接管和出站许可，再看物理尝试、报告与可验证回证。未知项单列，不通过重复发送探测。

```promql
sum by (result) (increase(iot_mq_outbox_relayed_total{svc=~"notify|notify-api"}[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"notify(-api|-egress)?"} | level=~"WARN|ERROR"
```

## 6. 处置

对照 notify-api 的选主、发布错误、目标流容量与回执。先修复原身份和 relay，仅按原行原消息键继续。出现写出不明先查询既有结果，不发起新的业务动作。

由值班人申请，通知负责人和独立审批人核准 DisableNotificationRoute 或 DisableChannel。紧急时在出口撤权，保留接管、报告和查询。恢复须核对批准修订、原许可与未知项，再分渠道开放。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至通知服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

最老时间持续低于 60 秒。原记录有发布结论，按同一键可核对下游接管、审计和防重。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/notify.md) · [实际规则](../../../../deploy/observability/prometheus/rules/notify.rules.yaml)
