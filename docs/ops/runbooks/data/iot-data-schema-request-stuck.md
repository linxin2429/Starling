# Runbook：IotDataSchemaRequestStuck

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataSchemaRequestStuck` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataSchemaRequestStuck
  expr: |
    max(iot_data_schema_request_age_seconds) > 60
      and max(iot_data_tdengine_circuit_state) == 0
  labels:
    severity: critical
    service: data
  annotations:
    summary: "时序熔断关闭但结构请求等待超过一分钟"
    description: "最久请求等待 {{ $value | humanizeDuration }}，当前 TDengine 熔断关闭。"
    runbook_url: "docs/ops/runbooks/data/iot-data-schema-request-stuck.md"
```

## 2. 含义

时序熔断关闭但结构请求等待超过一分钟。

## 3. 影响

写入补偿被阻塞，涉及新表或新列的批次可能耗尽重试。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_data_schema_request_age_seconds
```

```promql
iot_data_tdengine_circuit_state
```

```promql
sum by (source, result) (increase(iot_data_schema_requests_total[10m]))
```

```promql
iot_leader_is_leader{service="data-writer"}
```

确认 leader 存在，核对请求序号与已处理序号、product 解析、PG 锁等待及 DDL 超时。区分结构处理滞后和写入端旧缓存。

## 6. 处置

恢复 leader、依赖或 DDL 通道，等待退避重试。保留 pending 请求和原序号，不手工改成 done。

恢复后核实请求状态推进、等待时长回落，新结构数据正常写入。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
