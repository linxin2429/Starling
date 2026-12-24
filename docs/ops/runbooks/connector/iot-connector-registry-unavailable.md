# Runbook：IotConnectorRegistryUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorRegistryUnavailable` |
| 所属服务 | `connector` |
| 严重级别 | critical |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorRegistryUnavailable
  expr: |
    max by (instance) (
      min_over_time(iot_connector_lease_age_seconds[1m]) > 15
      and iot_connector_lease_age_seconds offset 1m > 15
      and iot_connector_lease_age_seconds > 15
    )
    or (
      min_over_time(instance:iot_connector_registry_unavailable:ratio_rate5m[2m]) > 0.05
      and instance:iot_connector_registry_unavailable:ratio_rate5m offset 2m > 0.05
      and instance:iot_connector_registry_unavailable:ratio_rate5m > 0.05
    )
  labels:
    severity: critical
    service: connector
  annotations:
    summary: "节点注册表续约或连接登记异常"
    description: "{{ $labels.instance }} 注册表不可用。当前值 {{ $value | humanize }} 优先表示连续 1 分钟超过 15 秒的续约年龄，否则为连续 2 分钟高于 0.05 的登记失败比例。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-registry-unavailable.md"
```

## 2. 含义

节点注册表续约或连接登记异常。

## 3. 影响

会话认领失败或租约过期，节点可能被回收，接入和下行受阻。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_connector_lease_age_seconds
```

```promql
instance:iot_connector_registry_unavailable:ratio_rate5m
```

```promql
sum by (result) (increase(iot_connector_reconcile_sessions_total[10m]))
```

区分单节点网络与 Valkey 整体故障。查租约键所在分片以及主从切换、持久化确认与连接池等待，核对是否已被回收。

## 6. 处置

恢复注册表和各主节点连通性。已被回收的旧节点按流程退出，不允许手工恢复墓碑节点。保留 epoch 及注册表索引。

恢复后确认新节点成功续约、登记错误率回落且不再写入失主节点。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
