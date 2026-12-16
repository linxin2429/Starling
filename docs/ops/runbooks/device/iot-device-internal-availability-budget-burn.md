# Runbook · IotDeviceInternalAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | critical / warning |
| 路由 | 平台值班 |
| 关联 SLO | internal-availability 99.95% |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# critical
(
  service:device_internal_errors:ratio_rate1h > (14.4 * 0.0005)
    and service:device_internal_errors:ratio_rate5m > (14.4 * 0.0005)
)
or
(
  service:device_internal_errors:ratio_rate6h > (6 * 0.0005)
    and service:device_internal_errors:ratio_rate30m > (6 * 0.0005)
)
```

```promql
# warning
(
  service:device_internal_errors:ratio_rate1d > (3 * 0.0005)
    and service:device_internal_errors:ratio_rate2h > (3 * 0.0005)
)
or
(
  service:device_internal_errors:ratio_rate3d > (1 * 0.0005)
    and service:device_internal_errors:ratio_rate6h > (1 * 0.0005)
)
```

## 2. 含义

内部 gRPC 服务的错误预算加速消耗。

## 3. 影响

产品删除会被阻止，设备接入、证书绑定或设备集合解析可能失败。权限与业务拒绝单独排查。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，30 分钟内争取缓解。warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (grpc_method, grpc_code, instance) (rate(grpc_server_handled_total{grpc_service="iot.device.v1.InternalService",grpc_code=~"Unknown|Internal|Unavailable|DataLoss|DeadlineExceeded"}[5m]))
```

按方法区分依赖。检查内部池、范围查询池和 product 回源，认证上下文还需检查 DEK 解密。对照调用方超时与服务端处理时长。

## 6. 处置

1. 错峰重启下游副本，限制范围查询。保持产品删除遇到计数失败即中止，保持身份校验失败即拒绝。
2. 恢复被耗尽的连接池和故障依赖。检查 product 到 device 的服务受众和解析目标，逐副本恢复内部流量。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

通过授权服务验证计数与身份查询，确认有设备的产品仍拒绝删除。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
