# Runbook · IotSchedulerCronPartitionLow

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerCronPartitionLow` |
| 所属服务 | `scheduler`，scheduler |
| 严重级别 | warning |
| 负责人 | 定时调度服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 定时器 scheduler](http://127.0.0.1:3000/d/iot-scheduler)，UID `iot-scheduler` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotSchedulerCronPartitionLow
  expr: |
    min(iot_scheduler_cron_future_partitions) < 2
  labels:
    severity: warning
    service: scheduler
  annotations:
    summary: "周期发生记录的未来分区不足"
    description: "可用的完整未来月仅剩 {{ $value }} 个，检查每日维护及月界。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-cron-partition-low.md"
```

## 2. 含义

周期发生记录的未来分区不足。初始阈值来自[领域设计](../../../design/p3-scheduler.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

切月后到期决定可能无法提交，导致分片反复重试和对账中断。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。按 owner 比较登记、决定、发布确认与消费端接管。核实全部分片和最近的配置修订。

```promql
min by (instance) (iot_scheduler_cron_future_partitions)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"scheduler"} | level=~"WARN|ERROR"
```

## 6. 处置

检查每日维护 Job 的终态、目标数据库、迁移身份和锁冲突。修复后以该身份运行 scheduler migrate partitions。核实未来分区的 UTC 边界、索引、RLS 和权限。

只由原 owner 以更高修订停用相关定义。已形成的决定、未发记录及消费方去重证据继续保留，不能通过重置游标回退。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至定时调度服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

未来至少两个完整月可用。维护可幂等重跑，最近一次作业成功，原到期决定继续推进。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-scheduler.md) · [实际规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml)
