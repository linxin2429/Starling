# Runbook · IotDeviceQueryTimeouts

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `services/device`，设备服务负责人 |
| 严重级别 | info |
| 路由 | 看板 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-16，promtool 规则测试，未进行生产故障演练 |

## 1. 告警定义

```promql
# info
sum(increase(iot_device_query_timeouts_total[10m])) > 20
```

## 2. 含义

十分钟内范围查询超时超过二十次。

## 3. 影响

列表、设备集合或导出会延迟或中断，调用方过快重试可能加重连接池等待。

## 4. 严重级别与响应时限

info 在日常巡检中跟踪，影响用户时按实际影响升级。

## 5. 排查步骤

先在 [iot-device](http://127.0.0.1:3000/d/iot-device) 确认时间范围和受影响实例，再按以下维度查询。

```promql
sum by (op) (increase(iot_device_query_timeouts_total[10m]))
```

区分 list、targets 与 export，核对 postgres-query 和业务池。对去标识化的 DSL 查看执行计划与锁等待，识别低选择性条件和大范围排序。

## 6. 处置

1. 错开导出和批量任务，建议使用产品或分组缩小范围并减少并发，保留租户隔离与查询限额。
2. 在有代表性的数据集复现，更新统计信息或经迁移评审增加索引。禁止直接放开 statement_timeout 或在生产执行无界扫描。
3. 涉及版本回退时遵循[公共回滚约束](README.md#发布与回滚)。操作、审批和核对结果写入事件记录。

## 7. 升级路径

按[值班升级流程](README.md#响应与升级)通知服务负责人。疑似越权、伪造或泄露立即通知安全值班。

## 8. 事后

相同选择性与分页条件下返回结果一致，超时和并发拒绝同时降低。 持续观察 30 分钟后关闭，记录时间线、影响范围与防复发措施。

## 9. 相关链接

[通用检查与值班索引](README.md) · [服务设计](../../../design/device.md) · [告警规则](../../../../deploy/observability/prometheus/rules/device.rules.yaml) · [安全策略](../../../../SECURITY.md)
