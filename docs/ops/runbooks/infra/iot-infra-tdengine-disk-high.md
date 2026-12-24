# Runbook：IotInfraTdengineDiskHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraTdengineDiskHigh` |
| 所属服务 | `infra` |
| 严重级别 | warning |
| 负责人 | 平台基础设施 |
| 值班组 | 平台基础设施 |
| 看板 | 基础设施（`iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotInfraTdengineDiskHigh
  expr: |
    taos_dnodes_info_disk_used / (taos_dnodes_info_disk_total > 0) > 0.8
  for: 10m
  labels:
    severity: warning
    service: infra
  annotations:
    summary: "TDengine 数据节点磁盘使用率超过 80%"
    description: "{{ $labels.dnode_ep }} 使用 {{ $value | humanizePercentage }}，已持续 10 分钟。"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-tdengine-disk-high.md"
```

## 2. 含义

TDengine 数据节点磁盘使用率超过 80%。

## 3. 影响

磁盘写满可能导致批写持续失败，读探测成功也不能证明已可写。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-infra` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
taos_dnodes_info_disk_used / (taos_dnodes_info_disk_total > 0)
```

```promql
taos_dnodes_info_disk_total - taos_dnodes_info_disk_used
```

```promql
sum by (db) (rate(iot_tdx_write_rows_total[5m]))
```

比较各节点实际剩余字节、增长速度、保留策略、日志与数据目录。核对文件系统挂载，估算从当前用量到满盘的时间。

## 6. 处置

增加有效存储容量或按已批准的保留策略处理过期数据，限制突发写入。禁止手工删除 TDengine 数据、WAL 或副本文件。

恢复后确认使用率回到安全水位，实际小批写入成功，写入熔断关闭。若与发布直接相关，按[数据面值班入口](../data/README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[数据面值班入口](../data/README.md) · [规则](../../../../deploy/observability/prometheus/rules/infra.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
