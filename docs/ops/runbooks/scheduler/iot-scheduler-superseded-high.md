# Runbook：IotSchedulerSupersededHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerSupersededHigh` |
| 所属服务 | `scheduler` |
| 严重级别 | warning |
| 负责人 | 数据面 scheduler |
| 值班组 | 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerSupersededHigh
  expr: |
    sum(increase(iot_scheduler_timer_operations_total{caller="processor", outcome="superseded"}[10m])) > 1000
      and sum(increase(iot_scheduler_timer_operations_total{caller="processor", outcome="superseded"}[10m]))
        / sum(increase(iot_scheduler_timer_operations_total{caller="processor", outcome=~"created|replaced|unchanged|superseded|quota_exceeded"}[10m])) > 0.2
  labels:
    severity: warning
    service: scheduler
  annotations:
    summary: "processor 大量离线登记因版本失效"
    description: "10 分钟内已有 {{ $value | humanize }} 条 superseded，占该调用方登记的 20% 以上。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-superseded-high.md"
```

## 2. 含义

processor 大量离线登记因版本失效。

## 3. 影响

断开登记失效时，已断开的设备可能保持在线。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (outcome) (increase(iot_scheduler_timer_operations_total{caller="processor"}[10m]))
```

对照取消量和 connector 重连量，按受控样本核对会话 epoch、登记版本、取消上限与最高版本的时间顺序。特别排查数据恢复后的回退和异常高版本。

## 6. 处置

先隔离异常取消来源，再修复版本分配或会话恢复流程。保留最高版本记录，按设备服务的会话恢复步骤核对状态，异常写入立即通知安全值班。

恢复后核实新断开事件能够登记并在防抖到期后产出 OFFLINE。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
