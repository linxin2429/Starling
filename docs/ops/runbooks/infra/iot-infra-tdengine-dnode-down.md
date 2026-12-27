# Runbook：IotInfraTdengineDnodeDown

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotInfraTdengineDnodeDown` |
| 所属服务 | `infra` |
| 严重级别 | critical |
| 负责人 | 平台基础设施 |
| 值班组 | 平台基础设施 |
| 看板 | 基础设施（`iot-infra`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotInfraTdengineDnodeDown
  expr: |
    taos_cluster_info_dnodes_alive < taos_cluster_info_dnodes_total
  for: 2m
  labels:
    severity: critical
    service: infra
  annotations:
    summary: "TDengine 存活数据节点少于集群登记数"
    description: "集群 {{ $labels.cluster_id }} 当前只有 {{ $value }} 个 dnode 存活，已持续 2 分钟。"
    runbook_url: "docs/ops/runbooks/infra/iot-infra-tdengine-dnode-down.md"
```

## 2. 含义

TDengine 存活数据节点少于集群登记数。

## 3. 影响

部分 vgroup 可用性降低，读写可能失败并使写入熔断。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-infra` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
taos_cluster_info_dnodes_alive
```

```promql
taos_cluster_info_dnodes_total
```

```promql
taos_cluster_info_vnodes_alive / (taos_cluster_info_vnodes_total > 0)
```

```promql
iot_data_tdengine_circuit_state
```

检查 taosKeeper 抓取和集群视图。授权 DBA 执行 `SHOW DNODES`，确认离线节点、心跳与受影响 vgroup，核对网络、磁盘挂载及近期维护。

## 6. 处置

恢复故障节点与原有数据卷。检查副本同步和数据完整性，禁止把删除节点或初始化空卷作为首次处理动作。写入暂停时按 EVENTS 最短缓冲窗口限流。

恢复后核对 dnode、mnode 和 vnode 在线数，检查缺失副本恢复及积压消化。若与发布直接相关，按[数据面值班入口](../data/README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[数据面值班入口](../data/README.md) · [规则](../../../../deploy/observability/prometheus/rules/infra.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
