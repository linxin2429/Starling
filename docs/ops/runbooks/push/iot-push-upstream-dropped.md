# Runbook：IotPushUpstreamDropped

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushUpstreamDropped` |
| 所属服务 | `push` |
| 严重级别 | warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushUpstreamDropped
  expr: |
    sum by (instance) (increase(iot_push_dropped_total{reason="upstream"}[5m])) > 0
  labels:
    severity: warning
    service: push
  annotations:
    summary: "实时订阅上游待处理消息溢出"
    description: "{{ $labels.instance }} 近 5 分钟丢弃 {{ $value | humanize }} 条上游更新。"
    runbook_url: "docs/ops/runbooks/push/iot-push-upstream-dropped.md"
```

## 2. 含义

实时订阅上游待处理消息溢出。

## 3. 影响

同一租户的多个连接可能同时缺少更新。会话收到 DataLoss，但已丢弃的更新不会重发。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, reason) (increase(iot_push_dropped_total[5m]))
```

```promql
sum by (cause) (increase(iot_push_data_loss_notices_total[5m]))
```

```promql
sum by (instance, event) (increase(iot_mq_connection_events_total{service="push"}[5m]))
```

查按租户合并的 WARN，比较该实例 CPU 和 rt 订阅突发。单租户待处理上限为 32768 条、32 MiB，区分上游丢弃和会话发送队列溢出。

## 6. 处置

限制突发来源并增加可用处理容量。确认受影响客户端收到上游中断通知，指导按业务接口补读当前状态。

恢复后核对连续两个计数周期无新增丢弃，最新状态可正常到达。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
