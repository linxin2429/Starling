# Runbook · IotDeviceInternalLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | critical / warning |
| 路由 | 平台值班 |
| 关联 SLO | internal-latency 99% 的点查询不超过 100ms |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# critical
(
  service:device_internal_slow:ratio_rate1h > (14.4 * 0.01)
    and service:device_internal_slow:ratio_rate5m > (14.4 * 0.01)
)
or
(
  service:device_internal_slow:ratio_rate6h > (6 * 0.01)
    and service:device_internal_slow:ratio_rate30m > (6 * 0.01)
)
```

```promql
# warning
(
  service:device_internal_slow:ratio_rate1d > (3 * 0.01)
    and service:device_internal_slow:ratio_rate2h > (3 * 0.01)
)
or
(
  service:device_internal_slow:ratio_rate3d > (1 * 0.01)
    and service:device_internal_slow:ratio_rate6h > (1 * 0.01)
)
```

## 2. 含义

内部三个点查询耗时超过 100ms 的比例偏高。

## 3. 影响

设备批量上线、签发前身份核对和产品删除检查可能超时。范围查询只影响可用性指标。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解。warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
histogram_quantile(0.99, sum by (grpc_method, le) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.device.v1.InternalService",grpc_method=~"CountProductDevices|ResolveDeviceAuthContext|ResolveDeviceIdentity"}[5m])))
```

查看耗时集中在哪个方法，检查 postgres-internal 的等待、PG 锁、product 缓存刷新与 postgres-dek。将尖峰与 connector 重连和缓存冷启动时间比较。

## 6. 处置

1. 暂停集中重启，分批恢复下游连接，先让内部池排队回落。验证数据库余量后才增加容量。
2. 按匿名化的查询形态复核执行计划，检查产品、设备名和租户索引是否命中。保留原有超时边界。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

按方法核对 P99 和三个点查询合并后的慢请求比例，防止高流量方法掩盖低频退化。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
