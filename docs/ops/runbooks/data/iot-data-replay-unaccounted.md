# Runbook：IotDataReplayUnaccounted

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataReplayUnaccounted` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 安全值班与 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataReplayUnaccounted
  expr: |
    round(consumer:iot_mq_replayed_messages:increase15m)
      > 1.05 * round(sum by (consumer) (increase(iot_data_dlq_replay_published_total[25h])))
    or
    (
      (consumer:iot_mq_replayed_messages:increase15m > 0)
        unless on (consumer) sum by (consumer) (iot_data_dlq_replay_published_total)
    )
  labels:
    severity: critical
    service: data
    team: security
  annotations:
    summary: "消费者收到无法由发布计数解释的重放消息"
    description: "{{ $labels.consumer }} 最近 15 分钟收到 {{ $value | humanize }} 条重放消息，超出 data-api 25 小时发布记录或来源未登记。"
    runbook_url: "docs/ops/runbooks/data/iot-data-replay-unaccounted.md"
```

## 2. 含义

消费者收到无法由发布计数解释的重放消息。

## 3. 影响

可能有绕过重放 API 的发布。计数比较不能证明每条消息获授权，同一消费者窗口内的合法重放可能掩盖少量异常。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
consumer:iot_mq_replayed_messages:increase15m
```

```promql
sum by (consumer) (increase(iot_data_dlq_replay_published_total[25h]))
```

```promql
sum by (consumer) (increase(iot_mq_replayed_messages_total[15m]))
```

```promql
up{service="data-api"}
```

按消费端比对原始 subject 和重放审计。发布窗口覆盖 EVENTS 保留期与延迟消费，并留 5% 外推余量。上行转存按全部脚本池合并，预期可能偏大。data-api 抓取前退出也可能造成误报。

## 6. 处置

保全消息标识、发布身份和审批记录。确认异常后立即收回可疑发布权限并暂停相关重放任务，逐条核对下游副作用。禁止以删除计数、清理流或追加伪造发布记录消除差异。

恢复后对照审计检查新重放可追溯，确认未登记消费者不再接收异常重放。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
