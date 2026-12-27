# Runbook：IotDataSchemaDrift

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataSchemaDrift` |
| 所属服务 | `data` |
| 严重级别 | critical |
| 负责人 | 数据面 data |
| 值班组 | 安全值班与 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataSchemaDrift
  expr: |
    max by (kind) (iot_data_schema_drifts) > 0
  labels:
    severity: critical
    service: data
    team: security
  annotations:
    summary: "发现平台未创建的时序结构"
    description: "{{ $labels.kind }} 类型存在 {{ $value | humanize }} 处未处置差异。"
    runbook_url: "docs/ops/runbooks/data/iot-data-schema-drift.md"
```

## 2. 含义

发现平台未创建的时序结构。

## 3. 影响

可能出现未授权的超级表、列、标签或字符串加宽，异常写入可能绕开专用适配器日志。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_data_schema_drifts
```

```promql
iot_data_schema_check_timestamp_seconds
```

```promql
sum by (op, result) (increase(iot_tdx_schema_ddl_total[10m]))
```

按 stable、column、tag、width 分类，与 schema 管理器预期和变更审计比较。即使 SQL 与 STMT 无告警也要检查 schemaless 写入来源。

## 6. 处置

保全当前结构和修改证据，隔离可疑访问并通知安全值班。由数据负责人核查差异后通过 schema 管理器制订兼容修复，禁止直接删表、删列或缩窄字段。

恢复后完成所有档位库结构核对并验证差异清零，检查是否存在数据污染。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
