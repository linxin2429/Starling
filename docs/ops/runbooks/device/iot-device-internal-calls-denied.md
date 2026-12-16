# Runbook · IotDeviceInternalCallsDenied

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | warning |
| 路由 | 平台值班 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# warning
sum by (caller, method) (increase(iot_device_internal_calls_total{result="denied"}[10m])) > 0
```

## 2. 含义

服务令牌已识别，但调用方没有对应方法的权限。

## 3. 影响

该次请求未向调用方返回设备数据。未登记主体或偏离预期的方法可能意味着凭据误用。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，4 小时内争取缓解。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (caller, method) (increase(iot_device_internal_calls_total{result="denied"}[10m]))
```

对照 device 配置中的签发方、服务名、主体类型与 internal.callers。核对发布顺序和调用方的方法。data 不能查询认证上下文。

## 6. 处置

1. 停止错误调用方重试。未知来源立即隔离并通知安全值班，保留脱敏调用记录。禁止放宽为任意 SERVICE。
2. 按契约修正调用方法或登记经评审的公钥和逐方法白名单。疑似密钥泄露时撤销旧签发方、轮换签名密钥并审计已获准调用。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

执行一次合法调用与一次非授权调用，分别得到预期结果。排除演练后观察拒绝增量归零。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
