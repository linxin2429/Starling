# Runbook · IotDeviceInternalCallsBurst

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | info |
| 路由 | 安全值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# info
sum by (caller, method) (increase(iot_device_internal_calls_total{method=~".*/(ResolveDeviceTargets|ResolveDeviceIdentity)", result="allowed"}[10m])) > 5000
  and sum by (caller, method) (increase(iot_device_internal_calls_total{method=~".*/(ResolveDeviceTargets|ResolveDeviceIdentity)", result="allowed"}[10m]))
    > 10 * (sum by (caller, method) (increase(iot_device_internal_calls_total{method=~".*/(ResolveDeviceTargets|ResolveDeviceIdentity)", result="allowed"}[1h] offset 10m)) / 6 or sum by (caller, method) (increase(iot_device_internal_calls_total{method=~".*/(ResolveDeviceTargets|ResolveDeviceIdentity)", result="allowed"}[10m])) * 0)
```

## 2. 含义

单个服务读取设备集合或身份的次数异常。

## 3. 影响

批量任务、证书操作或异常枚举均可能触发。可信服务可传入数据范围快照，需要核对发起用户。

## 4. 严重级别与响应时限

info 交当班安全人员核实来源。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (caller, method) (increase(iot_device_internal_calls_total{method=~".*/(ResolveDeviceTargets|ResolveDeviceIdentity)",result="allowed"}[10m]))
```

按 caller 与 method 对照 command、connector、push、data 或 pki 的来源和审计。push 在部门树或角色权限变化后会集中刷新设备可见性。对照变更时间与受影响的订阅数，检查刷新结束后流量是否回落。抽查任务发起用户、租户与范围快照，确认是否重复分页。新服务首次接入没有历史基线，应单独核对部署时间。

## 6. 处置

1. 暂停来源不明的任务，冻结疑似被滥用的服务身份。业务高峰时按租户降低并发。
2. 修复分页、重试上限与范围快照生成过程。无法解释的访问按安全事件清查暴露范围和签名凭据。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

确认请求量与任务量一致，跨租户和超出范围的查询无法取得设备身份。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
