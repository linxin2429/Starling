# Runbook · IotNotifyInternalCallSurge

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotNotifyInternalCallSurge` |
| 所属服务 | `notify`，notify-api 与 notify-egress |
| 严重级别 | warning |
| 负责人 | 通知服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 通知与站内信 notify](http://127.0.0.1:3000/d/iot-notify)，UID `iot-notify` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotNotifyInternalCallSurge
  expr: |
    sum by (method) (rate(iot_notify_internal_calls_total[5m])) > 100
    and count by (method) (iot_notify_internal_calls_total offset 65m)
    and (
      sum by (method) (rate(iot_notify_internal_calls_total[5m]))
        > 3 * sum by (method) (rate(iot_notify_internal_calls_total[1h] offset 5m))
    )
  for: 5m
  labels:
    severity: warning
    service: notify
  annotations:
    summary: "通知内部调用偏离近期基线"
    description: "{{ $labels.method }} 近 5 分钟 {{ $value | humanize }} 次每秒，持续 5 分钟超过 100 且高于前一小时均值 3 倍。"
    runbook_url: "docs/ops/runbooks/notify/iot-notify-internal-call-surge.md"
```

## 2. 含义

通知内部调用偏离近期基线。初始阈值来自[领域设计](../../../design/notify.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

领取、许可或报告可能出现过量重试，其他渠道会竞争同一控制面容量。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先看控制面接管和出站许可，再看物理尝试、报告与可验证回证。未知项单列，不通过重复发送探测。

```promql
sum by (method,caller,result) (rate(iot_notify_internal_calls_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"notify(-api|-egress)?"} | level=~"WARN|ERROR"
```

## 6. 处置

比较部署时刻、领取分片、报告失败与已发尝试。限制异常方法或调用身份的并发，先保留报告与回证链路。不要通过放宽凭据授权扩大吞吐。

由值班人申请，通知负责人和独立审批人核准 DisableNotificationRoute 或 DisableChannel。紧急时在出口撤权，保留接管、报告和查询。恢复须核对批准修订、原许可与未知项，再分渠道开放。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至通知服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

调用速率恢复正常区间，领取没有重复推进，报告存量和未决尝试下降。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/notify.md) · [实际规则](../../../../deploy/observability/prometheus/rules/notify.rules.yaml)
