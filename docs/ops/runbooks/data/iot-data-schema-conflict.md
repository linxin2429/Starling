# Runbook：IotDataSchemaConflict

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataSchemaConflict` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataSchemaConflict
  expr: |
    sum by (source, result) (increase(iot_data_schema_requests_total{result=~"PRODUCT_NOT_FOUND|DATABASE_MISSING|SCHEMA_CONFLICT|ROW_BUDGET_EXCEEDED"}[10m])) > 0
  labels:
    severity: warning
    service: data
  annotations:
    summary: "时序结构请求出现不可自动修复的失败"
    description: "{{ $labels.source }} 近 10 分钟返回 {{ $labels.result }} 共 {{ $value | humanize }} 次。请按失败原因核对。"
    runbook_url: "docs/ops/runbooks/data/iot-data-schema-conflict.md"
```

## 2. 含义

时序结构请求出现不可自动修复的失败。

## 3. 影响

产品历史数据可能缺列、拒写或进入死信。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (source, result) (increase(iot_data_schema_requests_total[10m]))
```

```promql
sum by (op, result) (increase(iot_tdx_schema_ddl_total[10m]))
```

```promql
iot_data_schema_drifts
```

PRODUCT_NOT_FOUND 查删除与物模型发布记录。DATABASE_MISSING 查档位库。SCHEMA_CONFLICT 对照主键、类型和标签。ROW_BUDGET_EXCEEDED 核算行宽与列数。

## 6. 处置

缺库按部署流程用 iotctl 补建。类型冲突或预算超限由产品和存储负责人确定兼容迁移，保留原数据。确认产品仍有效后再按授权处理死信。

恢复后核查对应请求重新处理成功、目标结构与预期一致。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
