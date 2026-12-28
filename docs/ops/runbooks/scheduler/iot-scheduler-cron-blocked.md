# Runbook · IotSchedulerCronBlocked

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerCronBlocked` |
| 所属服务 | `scheduler`，scheduler |
| 严重级别 | critical |
| 负责人 | 定时调度服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 定时器 scheduler](http://127.0.0.1:3000/d/iot-scheduler)，UID `iot-scheduler` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotSchedulerCronBlocked
  expr: |
    max(iot_scheduler_cron_blocked) > 0
  for: 1m
  labels:
    severity: critical
    service: scheduler
  annotations:
    summary: "存在不能继续求值的周期定义"
    description: "周期定义阻塞数为 {{ $value | humanize }}，已持续 1 分钟。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-cron-blocked.md"
```

## 2. 含义

存在不能继续求值的周期定义。初始阈值来自[领域设计](../../../design/p3-scheduler.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

个别周期定义不能推导下一时刻，其他分片仍可正常运行。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。按 owner 比较登记、决定、发布确认与消费端接管。核实全部分片和最近的配置修订。

```promql
sum by (owner,policy,result) (increase(iot_scheduler_cron_decisions_total{result="blocked"}[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"scheduler"} | level=~"WARN|ERROR"
```

## 6. 处置

通过 owner 查询被阻塞的定义、时区清单、版本和上一次有效修订。恢复原引用版本，或由登记方批准更高修订。禁止强制修改游标或用本地默认时区补算。

只由原 owner 以更高修订停用相关定义。已形成的决定、未发记录及消费方去重证据继续保留，不能通过重置游标回退。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至定时调度服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

受影响定义可以求值，业务方逐项复核跨日及时区变更边界，跳过和合并均有记录。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-scheduler.md) · [实际规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml)
