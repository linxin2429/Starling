# Runbook · IotSchedulerCronFireDelayHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotSchedulerCronFireDelayHigh` |
| 所属服务 | `scheduler`，scheduler |
| 严重级别 | critical / warning |
| 负责人 | 定时调度服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 定时器 scheduler](http://127.0.0.1:3000/d/iot-scheduler)，UID `iot-scheduler` |
| 关联 SLO | `cron-fire-delay` |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotSchedulerCronFireDelayHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (14.4 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (14.4 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (6 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (6 * 0.01)) without (sloth_window)
    )
  labels:
    service: scheduler
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/scheduler/iot-scheduler-cron-fire-delay-high.md
    summary: 周期到期在 1 秒内取得发布确认的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotSchedulerCronFireDelayHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (3 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (3 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (1 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="scheduler-cron-fire-delay", sloth_service="scheduler", sloth_slo="cron-fire-delay"} > (1 * 0.01)) without (sloth_window)
    )
  labels:
    service: scheduler
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/scheduler/iot-scheduler-cron-fire-delay-high.md
    summary: 周期到期在 1 秒内取得发布确认的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
```

## 2. 含义

按合格事件计算 30 天错误比例。周期到期在 1 秒内取得发布确认的目标为 99%。无合格请求时不产生错误比例。

短窗与长窗都超过预算倍数才触发。5 分钟和 1 小时超过 14.4 倍，或 30 分钟和 6 小时超过 6 倍时告急。2 小时和 1 天超过 3 倍，或 6 小时和 3 天超过 1 倍时提醒。

## 3. 影响

对应 SLO 可能提前耗尽预算。查看 `sloth_id` 区分目标。用真实业务记录核对最老未完成项，不能单凭当前分位数判定服务已恢复。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。按 owner 比较登记、决定、发布确认与消费端接管。核实全部分片和最近的配置修订。

```promql
slo:current_burn_rate:ratio{sloth_service="scheduler",sloth_slo=~"cron-fire-delay"}
slo:period_error_budget_remaining:ratio{sloth_service="scheduler",sloth_slo=~"cron-fire-delay"}
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"scheduler"} | level=~"WARN|ERROR"
```

## 6. 处置

比较触发与登记较晚时刻、决定、首次发布和 PubAck。查时钟、分片租约和 TIMERS 容量。先修复未确认阶段，再对账跳过与合并。

只由原 owner 以更高修订停用相关定义。已形成的决定、未发记录及消费方去重证据继续保留，不能通过重置游标回退。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至定时调度服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

发布链路恢复。尚未确认的最老工作、主动跳过和登记方的处理延迟均已单独核对。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-scheduler.md) · [实际规则](../../../../deploy/observability/prometheus/rules/scheduler.slo.rules.yaml)
