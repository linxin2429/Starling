# Runbook：IotDataWriterDependencyCircuitOpen

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataWriterDependencyCircuitOpen` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataWriterDependencyCircuitOpen
  expr: |
    max(iot_data_product_circuit_open == 1)
    or max(iot_data_schema_request_circuit_open == 1)
  for: 5m
  labels:
    severity: warning
    service: data
  annotations:
    summary: "产品解析或结构补偿熔断持续打开"
    description: "依赖熔断标志为 {{ $value }}，data-writer-tdengine 连续 5 分钟无法正常处理消息。"
    runbook_url: "docs/ops/runbooks/data/iot-data-writer-dependency-circuit-open.md"
```

## 2. 含义

产品解析或结构补偿熔断持续打开。

## 3. 影响

该副本暂停拉取时序事件。已有缓存可能使不同实例表现不一致。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_data_product_circuit_open
```

```promql
iot_data_schema_request_circuit_open
```

```promql
iot_mq_consumer_paused{consumer="data-writer-tdengine"}
```

```promql
iot_data_schema_request_age_seconds
```

先区分 product 回源失败和 PG 补偿通道故障。查缓存刷新、待处理 DDL、账号权限及 product 内部调用结果。

## 6. 处置

修复对应网络、身份或存储。保留缓存和待处理请求，避免重启全部副本产生集中回源。

恢复后检查熔断关闭、消费者恢复拉取且补偿请求得到处理。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
