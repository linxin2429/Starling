# Runbook · IotSchedulerCronOrphan

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerCronOrphan` |
| 所属服务 | `scheduler`，scheduler |
| 严重级别 | critical |
| 负责人 | 定时调度服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 定时器 scheduler](http://127.0.0.1:3000/d/iot-scheduler)，UID `iot-scheduler` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotSchedulerCronOrphan
  expr: |
    max(iot_scheduler_cron_orphans) > 0
  labels:
    severity: critical
    service: scheduler
  annotations:
    summary: "周期巡检发现孤儿或配额不一致"
    description: "最近巡检确认异常 {{ $value | humanize }} 项。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-cron-orphan.md"
```

## 2. 含义

周期巡检发现孤儿或配额不一致。初始阈值来自[领域设计](../../../design/p3-scheduler.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

定义、发生记录或配额的引用关系损坏，继续推进可能造成重复触发或超额准入。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。按 owner 比较登记、决定、发布确认与消费端接管。核实全部分片和最近的配置修订。

```promql
max by (instance) (iot_scheduler_cron_orphans)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"scheduler"} | level=~"WARN|ERROR"
```

## 6. 处置

隔离受影响的键，核对配置审计、登记方修订与 PG 原始记录。先验证孤儿与并发删除的区别，只有证据完整时才按业务流程修复。禁止直接清游标和手改计数。

只由原 owner 以更高修订停用相关定义。已形成的决定、未发记录及消费方去重证据继续保留，不能通过重置游标回退。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至定时调度服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

同一范围复检通过，活跃名额与有效定义一致，每个到期键只产生一次业务效果。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-scheduler.md) · [实际规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml)
