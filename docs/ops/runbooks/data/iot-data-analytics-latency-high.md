# Runbook · IotDataAnalyticsLatencyHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataAnalyticsLatencyHigh` |
| 所属服务 | `data`，data-api 与 data-writer |
| 严重级别 | critical / warning |
| 负责人 | 时序数据服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 时序数据 data](http://127.0.0.1:3000/d/iot-data)，UID `iot-data` |
| 关联 SLO | `state-latency`、`interpolation-latency`、`rollup-latency`、`rule-aggregate-latency` |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (14.4 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (14.4 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (6 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (6 * 0.01)) without (sloth_window)
    )
  labels:
    query: state
    service: data
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 状态区间查询在 2 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (3 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (3 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (1 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="data-state-latency", sloth_service="data", sloth_slo="state-latency"} > (1 * 0.01)) without (sloth_window)
    )
  labels:
    query: state
    service: data
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 状态区间查询在 2 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (14.4 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (14.4 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (6 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (6 * 0.01)) without (sloth_window)
    )
  labels:
    query: interpolation
    service: data
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 插值查询在 2 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (3 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (3 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (1 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="data-interpolation-latency", sloth_service="data", sloth_slo="interpolation-latency"} > (1 * 0.01)) without (sloth_window)
    )
  labels:
    query: interpolation
    service: data
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 插值查询在 2 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (14.4 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (14.4 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (6 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (6 * 0.01)) without (sloth_window)
    )
  labels:
    query: rollup
    service: data
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 汇总查询在 2 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (3 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (3 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (1 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="data-rollup-latency", sloth_service="data", sloth_slo="rollup-latency"} > (1 * 0.01)) without (sloth_window)
    )
  labels:
    query: rollup
    service: data
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 汇总查询在 2 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate5m{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (14.4 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1h{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (14.4 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate30m{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (6 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate6h{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (6 * 0.01)) without (sloth_window)
    )
  labels:
    query: rule_aggregate
    service: data
    severity: critical
    sloth_severity: page
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 规则聚合查询在 4 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
- alert: IotDataAnalyticsLatencyHigh
  expr: |
    (
        max(slo:sli_error:ratio_rate2h{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (3 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate1d{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (3 * 0.01)) without (sloth_window)
    )
    or
    (
        max(slo:sli_error:ratio_rate6h{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (1 * 0.01)) without (sloth_window)
        and
        max(slo:sli_error:ratio_rate3d{sloth_id="data-rule-aggregate-latency", sloth_service="data", sloth_slo="rule-aggregate-latency"} > (1 * 0.01)) without (sloth_window)
    )
  labels:
    query: rule_aggregate
    service: data
    severity: warning
    sloth_severity: ticket
  annotations:
    description: 滚动 30 天目标为 99%，当前短窗错误比例为 {{ $value | humanizePercentage }}。请核对快慢窗口及未完成项。
    runbook_url: docs/ops/runbooks/data/iot-data-analytics-latency-high.md
    summary: 规则聚合查询在 4 秒内完成的错误预算消耗过快
    title: '{{ $labels.sloth_service }} {{ $labels.sloth_slo }} 预算告警'
```

## 2. 含义

按合格事件计算 30 天错误比例。状态区间查询在 2 秒内完成、插值查询在 2 秒内完成、汇总查询在 2 秒内完成、规则聚合查询在 4 秒内完成的目标为 99%。无合格请求时不产生错误比例。

短窗与长窗都超过预算倍数才触发。5 分钟和 1 小时超过 14.4 倍，或 30 分钟和 6 小时超过 6 倍时告急。2 小时和 1 天超过 3 倍，或 6 小时和 3 天超过 1 倍时提醒。

## 3. 影响

对应 SLO 可能提前耗尽预算。查看 `sloth_id` 区分目标。用真实业务记录核对最老未完成项，不能单凭当前分位数判定服务已恢复。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先区分交互请求与写入义务。按原切点、覆盖修订和来源确认顺序复核，不将无数据解释为零。

```promql
slo:current_burn_rate:ratio{sloth_service="data",sloth_slo=~"state-latency|interpolation-latency|rollup-latency|rule-aggregate-latency"}
slo:period_error_budget_remaining:ratio{sloth_service="data",sloth_slo=~"state-latency|interpolation-latency|rollup-latency|rule-aggregate-latency"}
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"data(-api|-writer)?"} | level=~"WARN|ERROR"
```

## 6. 处置

区分交互和后台查询池，检查设备复核、排队、驱动未退出语句及跨库重排放大。先暂停历史重算，保护交互查询，不改变查询窗口或跳过授权。

限制新导出与历史重算，保留原始写入、凭证处理和原批次对账。旧版不能识别新证明时必须先封存可信边界。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至时序数据服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

对照同类真实请求的设备复核至完整返回时延。超时已纳入统计，跨库结果与原始记录一致。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-data.md) · [实际规则](../../../../deploy/observability/prometheus/rules/data.slo.rules.yaml)
