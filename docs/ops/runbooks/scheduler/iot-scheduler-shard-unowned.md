# Runbook：IotSchedulerShardUnowned

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerShardUnowned` |
| 所属服务 | `scheduler` |
| 严重级别 | critical |
| 负责人 | 数据面 scheduler |
| 值班组 | 数据面 scheduler |
| 看板 | 定时器 scheduler（`iot-scheduler`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotSchedulerShardUnowned
  expr: |
    (count(max by (election) (iot_leader_is_leader{election=~"shard-[0-9]+[.]scheduler"}) == 1) or vector(0)) < 16
  for: 1m
  labels:
    severity: critical
    service: scheduler
  annotations:
    summary: "有持有者的调度分片少于 16 个"
    description: "持续 1 分钟，当前仅 {{ $value }} 个不同分片有持有者，抓取完全缺失也会触发。"
    runbook_url: "docs/ops/runbooks/scheduler/iot-scheduler-shard-unowned.md"
```

## 2. 含义

有持有者的调度分片少于 16 个。

## 3. 影响

无主分片停止投递。若全部样本缺失，无法从此指标确认实际持有状态。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。

## 5. 排查步骤

在 `iot-scheduler` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_leader_is_leader{election=~"shard-[0-9]+[.]scheduler"}
```

```promql
up{service="scheduler"}
```

先区分监控中断和真实失主。对比每个 election 的实例，查取得、让出、续约日志，确认 NATS KV 连通、平台账号能够访问 PG。不能投递的副本会退出竞争。

## 6. 处置

恢复抓取或修复 NATS 和数据库。维持可用副本，等待正常租约竞争，禁止手动占用分片或清空 bucket。

恢复后确认 16 个不同分片分别只有一个稳定持有者，投递滞后回落。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/scheduler.rules.yaml) · [服务设计](../../../design/scheduler.md) · [可观测性规范](../../../standards/observability.md)
