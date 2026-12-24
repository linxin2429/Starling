# Runbook：IotDataReaderAdapterWrite

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataReaderAdapterWrite` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 安全值班与 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataReaderAdapterWrite
  expr: |
    max by (operation) (max_over_time(iot_data_reader_adapter_writes_total[10m])) > 0
  labels:
    severity: critical
    service: data
    team: security
  annotations:
    summary: "专用只读适配器出现写入尝试"
    description: "读实例的 {{ $labels.operation }} 记录计数近 10 分钟最高为 {{ $value | humanize }}。立即按 ADR-0046 隔离核查。"
    runbook_url: "docs/ops/runbooks/data/iot-data-reader-adapter-write.md"
```

## 2. 含义

专用只读适配器出现写入尝试。

## 3. 影响

TDengine 社区版读账号仍可能写入。INSERT 或 STMT 包括失败尝试，日志本身不能证明写入成功或没有其他写入。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
max_over_time(iot_data_reader_adapter_writes_total[10m])
```

```promql
up{job="otel-tdengine-reader"}
```

```promql
iot_data_schema_drifts
```

按[读端日志说明](README.md)查脱敏事件和操作类型。核对专用适配器、来源 Pod、时间、网络策略和审计。原始 CSV 可能包含敏感 SQL 与绑定值，只允许获授权人员在受控环境取证。

## 6. 处置

立即隔离异常 data-api 与读适配器，保留证据并轮换读账号凭据。核对受影响表的数据和 schema 差异，包含不会记录到 SQL 日志的 schemaless 路径。重新验证读写隔离和告警后才能恢复。

恢复后核查两类 CSV 的采集、专用网络策略和只读句柄，确认没有新增尝试。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
