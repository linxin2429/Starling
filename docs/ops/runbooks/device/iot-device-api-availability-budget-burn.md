# Runbook · IotDeviceApiAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | critical / warning |
| 路由 | 平台值班 |
| 关联 SLO | api-availability 99.9% |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# critical
(
  service:device_api_errors:ratio_rate1h > (14.4 * 0.001)
    and service:device_api_errors:ratio_rate5m > (14.4 * 0.001)
)
or
(
  service:device_api_errors:ratio_rate6h > (6 * 0.001)
    and service:device_api_errors:ratio_rate30m > (6 * 0.001)
)
```

```promql
# warning
(
  service:device_api_errors:ratio_rate1d > (3 * 0.001)
    and service:device_api_errors:ratio_rate2h > (3 * 0.001)
)
or
(
  service:device_api_errors:ratio_rate3d > (1 * 0.001)
    and service:device_api_errors:ratio_rate6h > (1 * 0.001)
)
```

## 2. 含义

北向设备、分组或文件任务请求出现服务端错误。

## 3. 影响

用户可能无法管理设备。超时的写入可能已提交，盲目重试会造成重复任务。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解。warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (grpc_method, grpc_code, instance) (rate(grpc_server_handled_total{grpc_service=~"iot[.]device[.]v1[.](Device|DeviceGroup|DeviceImportTask|DeviceExportTask)Service",grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[5m]))
```

对照网关同一路由与设备实例的错误。仅密钥相关方法失败时查 postgres-dek 池与 KEK 版本，仅文件任务失败时查 S3。所有方法同时失败时检查业务池、iam 和就绪探针。

## 6. 处置

1. 摘除异常实例，保留可用容量。限制新的大批量任务。重新提交前按设备名或任务名查询上次请求结果。
2. 恢复故障依赖或回滚引入错误的服务版本。核对所有存量 DEK 的 KEK 版本均可读取，禁止以新随机值覆盖现有 KEK。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

通过网关查询演示设备与分组，确认失败方法重新成功，5 分钟和 1 小时错误比例持续回落。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
