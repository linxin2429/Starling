# Runbook：IotSchedulerInternalCallsBurst

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerInternalCallsBurst` |
| 所属服务 | `scheduler` |
| 严重级别 | info |
| 负责人 | 数据面 scheduler |
| 值班组 | 安全值班与 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerInternalCallsBurst
  expr: |
    label_replace(
      (sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"created|replaced|unchanged|superseded|quota_exceeded"}[10m])) > 50000)
      and on (caller)
      (sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"created|replaced|unchanged|superseded|quota_exceeded"}[10m]))
        > 10 / 6 * (sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"created|replaced|unchanged|superseded|quota_exceeded"}[1h] offset 10m))
          or on (caller) 0 * sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"created|replaced|unchanged|superseded|quota_exceeded"}[10m])))),
      "operation", "schedule", "", "")
    or
    label_replace(
      (sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"canceled|not_found|kept_newer"}[10m])) > 50000)
      and on (caller)
      (sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"canceled|not_found|kept_newer"}[10m]))
        > 10 / 6 * (sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"canceled|not_found|kept_newer"}[1h] offset 10m))
          or on (caller) 0 * sum by (caller) (increase(iot_scheduler_timer_operations_total{outcome=~"canceled|not_found|kept_newer"}[10m])))),
      "operation", "cancel", "", "")
  labels:
    severity: info
    service: scheduler
    team: security
  annotations:
    summary: "调度登记或取消条目数异常突增"
    description: "{{ $labels.caller }} 的 {{ $labels.operation }} 在 10 分钟内处理 {{ $value | printf \"%.0f\" }} 条，超过 5 万条且超过前一小时折算基线的 10 倍。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-internal-calls-burst.md"
```

## 2. 含义

调度登记或取消条目数异常突增。

## 3. 影响

合法设备重连也会引起突增。批量取消可能提高最高版本，造成后续离线登记连续失效。

## 4. 严重级别与响应时限

- 安全值班确认来源并在下一个工作日前记录结论，可疑调用立即按安全事件升级。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (caller, outcome) (increase(iot_scheduler_timer_operations_total[10m]))
```

```promql
sum by (result) (increase(iot_connector_connects_total[10m]))
```

逐条对比同一调用方的登记、取消和 connector 上线数。批量调用最多 500 条，尤其要核对少量 RPC 携带大量取消的情况。追查异常 max_version 和 superseded 占比。

## 6. 处置

已确认的重连尖峰记录来源和持续时间。异常调用立即隔离对应服务身份并通知安全值班，核对受影响版本保留期内的设备在线状态，禁止清空版本约束。

恢复后确认来源消失或合理可解释，新登记能正常生效。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
