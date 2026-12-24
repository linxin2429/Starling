# Runbook：IotSchedulerInternalCallsDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerInternalCallsDenied` |
| 所属服务 | `scheduler` |
| 严重级别 | warning |
| 负责人 | 数据面 scheduler |
| 值班组 | 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerInternalCallsDenied
  expr: |
    sum by (caller, method) (increase(iot_scheduler_internal_calls_total{result="denied"}[10m])) > 0
  labels:
    severity: warning
    service: scheduler
  annotations:
    summary: "调度内部调用被拒绝"
    description: "{{ $labels.caller }} 调用 {{ $labels.method }} 在 10 分钟内被拒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-internal-calls-denied.md"
```

## 2. 含义

调度内部调用被拒绝。

## 3. 影响

合法调用配置错误会导致补登记积压。未知来源可能在尝试越权操作。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (caller, method, result) (increase(iot_scheduler_internal_calls_total[10m]))
```

定位方法、调用方与首次拒绝时间。核对服务身份、签发密钥和白名单变更，检查调用方是否跨越其支持的定时器类型。

## 6. 处置

恢复匹配的服务身份与授权配置。未知调用方交安全人员调查并隔离，禁止为消除告警扩大权限。

恢复后确认受信调用成功，越权调用仍被拒且异常来源停止重试。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
