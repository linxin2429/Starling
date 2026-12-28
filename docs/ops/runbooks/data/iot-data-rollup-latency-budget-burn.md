# Runbook · IotDataRollupLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataRollupLatencyBudgetBurn` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | critical / warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | `hour-publication`、`day-publication` |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataRollupLatencyBudgetBurn
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (14.4 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (14.4 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (6 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (6 * 0.01)) without (sloth_window)
    )
  labels:
    granularity: hour
    service: data
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-rollup-latency-budget-burn.md
    summary: 近期小时汇总在 900 秒内完整发布的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataRollupLatencyBudgetBurn
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (3 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (3 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (1 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="data-hour-publication", sloth_service="data", sloth_slo="hour-publication"} > (1 * 0.01)) without (sloth_window)
    )
  labels:
    granularity: hour
    service: data
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-rollup-latency-budget-burn.md
    summary: 近期小时汇总在 900 秒内完整发布的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataRollupLatencyBudgetBurn
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (14.4 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (14.4 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (6 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (6 * 0.01)) without (sloth_window)
    )
  labels:
    granularity: day
    service: data
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-rollup-latency-budget-burn.md
    summary: 近期日汇总在 3600 秒内完整发布的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataRollupLatencyBudgetBurn
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (3 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (3 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (1 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="data-day-publication", sloth_service="data", sloth_slo="day-publication"} > (1 * 0.01)) without (sloth_window)
    )
  labels:
    granularity: day
    service: data
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-rollup-latency-budget-burn.md
    summary: 近期日汇总在 3600 秒内完整发布的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
```

## 2. 含义

按合格事件计算 30 天错误比例。近期小时汇总在 900 秒内完整发布、近期日汇总在 3600 秒内完整发布的目标为 99%。无合格请求时不产生错误比例。

短窗与长窗都超过预算倍数才触发。5 分钟和 1 小时超过 14.4 倍，或 30 分钟和 6 小时超过 6 倍时告急。2 小时和 1 天超过 3 倍，或 6 小时和 3 天超过 1 倍时提醒。

## 3. 影响

对应 SLO 可能提前耗尽预算。查看 `sloth_id` 区分目标。用真实业务记录核对最老未完成项，不能单凭当前分位数判定服务已恢复。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
slo:current_burn_rate:ratio{sloth_service="data",sloth_slo=~"hour-publication|day-publication"}
slo:period_error_budget_remaining:ratio{sloth_service="data",sloth_slo=~"hour-publication|day-publication"}
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

按原目标时刻检查完整前缀、计划触发、批次生成和切换。优先近期窗口，保留旧代为 STALE。补算另计，禁止把补算完成时间当成首次发布。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

按原目标与完整代首次发布核对。逾期未发布和无统计的窗口已另行排查。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.slo.rules.yaml)
