# Runbook：IotDataDlqReplayed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataDlqReplayed` |
| 所属服务 | `data` |
| 严重级别 | info |
| 负责人 | 数据面 data |
| 值班组 | 安全值班与 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataDlqReplayed
  expr: |
    sum(increase(iot_data_dlq_operations_total{operation="replay",result="succeeded"}[10m])) > 0
  labels:
    severity: info
    service: data
    team: security
  annotations:
    summary: "data 执行了死信重放"
    description: "10 分钟内成功重放 {{ $value | humanize }} 条，包含批量任务。"
    runbook_url: "docs/ops/runbooks/data/iot-data-dlq-replayed.md"
```

## 2. 含义

data 执行了死信重放。

## 3. 影响

重放会重新进入原消费链路并可能触发业务副作用，需有可验证授权。

## 4. 严重级别与响应时限

- 安全值班确认来源并在下一个工作日前记录结论，可疑调用立即按安全事件升级。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (operation, result) (increase(iot_data_dlq_operations_total[10m]))
```

```promql
sum by (consumer) (increase(iot_data_dlq_replay_published_total[25h]))
```

```promql
consumer:iot_mq_replayed_messages:increase15m
```

比对变更工单、调用主体、重放任务和逐次审计，检查范围、原始 subject 与允许的消费者。批量任务按消息计数。

## 6. 处置

确认计划内重放并记录结果。未授权时立即按权限停止任务并隔离操作身份，追查已经发布的消息和下游影响。

恢复后核对实际消费及审计数量，未解释的差异进入安全调查。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
