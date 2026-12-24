# Runbook：IotDataTslDeadLetter

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataTslDeadLetter` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataTslDeadLetter
  expr: |
    sum(increase(iot_mq_dlq_messages_total{consumer="data-dom-tsl"}[5m])) > 0
  labels:
    severity: critical
    service: data
  annotations:
    summary: "物模型发布事件进入死信"
    description: "data-dom-tsl 在 5 分钟内新增 {{ $value | humanize }} 条死信。"
    runbook_url: "docs/ops/runbooks/data/iot-data-tsl-dead-letter.md"
```

## 2. 含义

物模型发布事件进入死信。

## 3. 影响

时序表结构可能落后于已发布物模型，后续写入依赖补偿甚至继续失败。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (reason) (increase(iot_mq_dlq_messages_total{consumer="data-dom-tsl"}[5m]))
```

```promql
sum by (source, result) (increase(iot_data_schema_requests_total[10m]))
```

```promql
iot_data_schema_request_age_seconds
```

从审计核对产品发布版本和 DDL 请求状态，检查 PG 请求落库、schema leader 与数据库初始化情况。

## 6. 处置

恢复结构管理器和请求写入。先核验权威物模型，再按授权重放可重放的发布事件，由管理器补齐结构。禁止直接改超级表。

恢复后检查对应版本已成功处理并可写入，核对没有未解释的结构差异。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
