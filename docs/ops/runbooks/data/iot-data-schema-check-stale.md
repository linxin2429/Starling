# Runbook：IotDataSchemaCheckStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataSchemaCheckStale` |
| 所属服务 | `data` |
| 严重级别 | warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataSchemaCheckStale
  expr: |
    absent(iot_data_schema_check_timestamp_seconds)
  for: 10m
  labels:
    severity: warning
    service: data
    cause: missing
  annotations:
    summary: "时序结构核对长期未完成或监控缺失"
    description: "结构核对时间已连续 10 分钟缺失，缺失标志为 {{ $value }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-schema-check-stale.md"

- alert: IotDataSchemaCheckStale
  expr: |
    time() - max(iot_data_schema_check_timestamp_seconds) > 10800
  labels:
    severity: warning
    service: data
    cause: stale
  annotations:
    summary: "时序结构核对长期未完成或监控缺失"
    description: "距上次全量结构核对已过 {{ $value | humanizeDuration }}，超过 3 小时。"
    runbook_url: "docs/ops/runbooks/data/iot-data-schema-check-stale.md"
```

## 2. 含义

时序结构核对长期未完成或监控缺失。

## 3. 影响

无法及时识别未授权的结构变化，特别是不会进入适配器 SQL 日志的路径。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_data_schema_check_timestamp_seconds
```

```promql
iot_leader_is_leader{service="data-writer"}
```

```promql
up{service="data-writer"}
```

先区分 missing 与 stale。检查 schema 选主、最近一次所有档位库核对、元数据读取权限和存储时延。当选时间会初始化时间戳，反复换主也要核实实际完整轮次。

## 6. 处置

恢复采集、租约、元数据与 PG 访问，确认全量核对能够完成。禁止手动前推时间戳，未恢复前限制高风险读端变更。

恢复后核实所有档位库均已核对，发现的差异按结构漂移手册处理。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
