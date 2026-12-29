# Runbook：IotConnectorUplinkBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorUplinkBudgetBurn` |
| 所属服务 | `connector` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | uplink-availability（99.95%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorUplinkBudgetBurn
  expr: |
    (service:connector_uplink_availability:ratio_rate1h > (14.4 * 0.0005)
      and service:connector_uplink_availability:ratio_rate5m > (14.4 * 0.0005))
    or
    (service:connector_uplink_availability:ratio_rate6h > (6 * 0.0005)
      and service:connector_uplink_availability:ratio_rate30m > (6 * 0.0005))
  labels:
    severity: critical
    service: connector
  annotations:
    summary: "QoS 1 和 2 上行提交可用性预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-uplink-budget-burn.md"

- alert: IotConnectorUplinkBudgetBurn
  expr: |
    (service:connector_uplink_availability:ratio_rate1d > (3 * 0.0005)
      and service:connector_uplink_availability:ratio_rate2h > (3 * 0.0005))
    or
    (service:connector_uplink_availability:ratio_rate3d > (1 * 0.0005)
      and service:connector_uplink_availability:ratio_rate6h > (1 * 0.0005))
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "QoS 1 和 2 上行提交可用性预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-uplink-budget-burn.md"
```

## 2. 含义

QoS 1 和 2 上行提交可用性预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

上行无法得到 PubAck 时设备收到否定确认或断开，可能持续重发。QoS 0 与业务拒绝不计入此预算。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, qos, result) (rate(iot_connector_uplink_results_total[5m]))
```

```promql
histogram_quantile(0.99, sum by (le, instance) (rate(iot_connector_uplink_commit_duration_seconds_bucket[5m])))
```

```promql
iot_connector_uplink_partition_stalled
```

```promql
iot_mq_stream_buffer_seconds{stream=~"UPLINK_[0-9]+"}
```

按 QoS 和分区比较提交失败，核对 NATS 发布权限、流空间、在途名额与 processor 消费。区分无效信封和提交不可用。

在「上行排队与设备确认」按实例对照同一时间段。各阶段的样本集合不同，不能直接相减 P99。

- 字节等待升高时，检查大包、读写缓慢的设备和停顿分区。每实例 256 MiB 按分区均分，8 分区下单分区预留满 32 MiB 就会排队。
- 提交名额等待升高时，结合在途数与提交时延区分连接窗口拥塞和总线变慢。提交计时从取得名额后开始。
- 仅确认时延升高时，检查正文读取、同连接较早的确认和套接字写入。确认指标只统计成功写出的 PUBACK 与 PUBREC，包含否定确认，需结合断开率和客户端实测判断影响。

## 6. 处置

恢复 UPLINK 发布确认及消费，按容量增加流存储。维持成功确认晚于 JetStream PubAck，禁止用提前确认降低错误率。

恢复后核对 committed 比例及处理侧接收，抽样消息在 UPLINK 可追溯。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
