# Runbook：IotInfraTdengineSubtablesSurge

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraTdengineSubtablesSurge` |
| 所属服务 | `infra` |
| 严重级别 | warning |
| 负责人 | 平台基础设施 |
| 值班组 | 平台基础设施 |
| 看板 | 基础设施（`iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotInfraTdengineSubtablesSurge
  expr: |
    taos_cluster_info_tbs_total > 10000
      and taos_cluster_info_tbs_total > 1.2 * (taos_cluster_info_tbs_total offset 24h)
  labels:
    severity: warning
    service: infra
  annotations:
    summary: "TDengine 子表超过一万张且一天增长超过 20%"
    description: "集群 {{ $labels.cluster_id }} 当前 {{ $value | humanize }} 张，核对设备接入与建表来源。"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-tdengine-subtables-surge.md"
```

## 2. 含义

TDengine 子表超过一万张且一天增长超过 20%。

## 3. 影响

异常基数增长可能耗尽元数据和磁盘容量，也可能来自未经授权的写入。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-infra` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
taos_cluster_info_tbs_total
```

```promql
taos_cluster_info_tbs_total - taos_cluster_info_tbs_total offset 24h
```

```promql
sum by (database_name) (taos_taosd_vgroups_info_tables_num)
```

```promql
iot_data_schema_drifts
```

先对比 24 小时前同集群的总量，按数据库与 vgroup 分解新增规模。核对设备导入、产品发布、档位切换与专用读适配器异常。

## 6. 处置

正常增长按容量计划扩容。异常增长先隔离错误生产方并保全审计，由数据负责人核对表名和不可变标签，禁止直接按名称批量删表。

恢复后确认新增量与业务计划一致，检查存储余量和结构差异。若与发布直接相关，按[数据面值班入口](../data/README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[数据面值班入口](../data/README.md) · [规则](../../../../deploy/observability/prometheus/rules/infra.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
