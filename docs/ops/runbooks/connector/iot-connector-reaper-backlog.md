# Runbook：IotConnectorReaperBacklog

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotConnectorReaperBacklog` |
| 所属服务 | `connector` |
| 严重级别 | warning |
| 负责人 | 数据面 connector |
| 值班组 | 数据面 connector |
| 看板 | 设备接入 connector（`iot-connector`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotConnectorReaperBacklog
  expr: |
    max(iot_connector_expired_nodes) > 0
  for: 2m
  labels:
    severity: warning
    service: connector
  annotations:
    summary: "过期节点连续两分钟未回收完"
    description: "仍有 {{ $value | humanize }} 个租约过期节点未被回收完。"
    runbook_url: "docs/ops/runbooks/connector/iot-connector-reaper-backlog.md"
```

## 2. 含义

过期节点连续两分钟未回收完。

## 3. 影响

失联节点的会话可能仍显示在线，下行路由可能指向无响应节点。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-connector` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_connector_expired_nodes
```

```promql
sum(rate(iot_connector_reaped_sessions_total[5m]))
```

```promql
iot_connector_lease_age_seconds
```

```promql
iot_connector_conn_events_pending
```

核实过期节点状态、回收者选主和各分区 UPLINK 的可用性，区分大节点回收中和回收进度停滞。

已回收会话数不增长，且领导者日志反复出现 `reaper_tombstone`，说明节点墓碑没有得到从库确认，回收者因此不清理会话，也不发离线事件。在墓碑键 `iot:node:<节点 ID>` 所在分片的主节点执行 `INFO replication`，核对在线从库数不少于 `registry.wait_replicas`，主从都已开启 AOF。

按过期会话数除以回收速率估算清理时间，另计扫描与选主。生产默认每秒 1700 条，五万会话约 29.4 秒。计划摘流的下线额度与故障回收独立，摘流超时要保留租约供回收。十万专项的加速参数仅用于隔离试验，排查时同时核对 TIMERS、scheduler 和 device-status 积压。

## 6. 处置

恢复回收者、Valkey 与离线事件发布，按余量提升回收能力。不要直接删除会话索引或手工伪造离线事件。

从库中断时恢复从库，下一轮会自动重新确认并继续回收。不要为了尽快回收而调低 `registry.wait_replicas`，否则随后换主会丢失墓碑，旧实例恢复后其设备实际在线却显示离线。

恢复后确认已回收会话增加、过期节点归零且新会话未被误删。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/connector.rules.yaml) · [服务设计](../../../design/connector.md) · [可观测性规范](../../../standards/observability.md)
