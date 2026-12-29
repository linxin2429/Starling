# Runbook：IotDataQueryLatencyHigh

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataQueryLatencyHigh` |
| 所属服务 | `data` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 data |
| 值班组 | 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | latest-latency（99%）、raw-latency（99%）、aggregate-latency（99%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataQueryLatencyHigh
  expr: |
    label_replace(
      (service:data_latest_latency:ratio_rate1h > (14.4 * 0.01)
        and service:data_latest_latency:ratio_rate5m > (14.4 * 0.01))
      or
      (service:data_latest_latency:ratio_rate6h > (6 * 0.01)
        and service:data_latest_latency:ratio_rate30m > (6 * 0.01)),
      "query", "latest", "", "")
    or
    label_replace(
      (service:data_raw_latency:ratio_rate1h > (14.4 * 0.01)
        and service:data_raw_latency:ratio_rate5m > (14.4 * 0.01))
      or
      (service:data_raw_latency:ratio_rate6h > (6 * 0.01)
        and service:data_raw_latency:ratio_rate30m > (6 * 0.01)),
      "query", "raw", "", "")
    or
    label_replace(
      (service:data_aggregate_latency:ratio_rate1h > (14.4 * 0.01)
        and service:data_aggregate_latency:ratio_rate5m > (14.4 * 0.01))
      or
      (service:data_aggregate_latency:ratio_rate6h > (6 * 0.01)
        and service:data_aggregate_latency:ratio_rate30m > (6 * 0.01)),
      "query", "aggregate", "", "")
  labels:
    severity: critical
    service: data
  annotations:
    summary: "查询时延预算超标"
    description: "{{ $labels.query }} 30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-query-latency-high.md"

- alert: IotDataQueryLatencyHigh
  expr: |
    label_replace(
      (service:data_latest_latency:ratio_rate1d > (3 * 0.01)
        and service:data_latest_latency:ratio_rate2h > (3 * 0.01))
      or
      (service:data_latest_latency:ratio_rate3d > (1 * 0.01)
        and service:data_latest_latency:ratio_rate6h > (1 * 0.01)),
      "query", "latest", "", "")
    or
    label_replace(
      (service:data_raw_latency:ratio_rate1d > (3 * 0.01)
        and service:data_raw_latency:ratio_rate2h > (3 * 0.01))
      or
      (service:data_raw_latency:ratio_rate3d > (1 * 0.01)
        and service:data_raw_latency:ratio_rate6h > (1 * 0.01)),
      "query", "raw", "", "")
    or
    label_replace(
      (service:data_aggregate_latency:ratio_rate1d > (3 * 0.01)
        and service:data_aggregate_latency:ratio_rate2h > (3 * 0.01))
      or
      (service:data_aggregate_latency:ratio_rate3d > (1 * 0.01)
        and service:data_aggregate_latency:ratio_rate6h > (1 * 0.01)),
      "query", "aggregate", "", "")
  labels:
    severity: warning
    service: data
  annotations:
    summary: "查询时延预算超标"
    description: "{{ $labels.query }} 30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/data/iot-data-query-latency-high.md"
```

## 2. 含义

查询时延预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

相应查询类别可能排队、超时或触发回退。三类时延独立统计，分别为最新值 100 毫秒、原始数据 500 毫秒、聚合 2 秒。原始数据的预算按请求合计，包含原始属性、设备日志、任务尝试与 OTA 流水。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, query) (rate(iot_data_query_duration_seconds_bucket[5m])))
```

```promql
histogram_quantile(0.99, sum by (le, query_kind) (rate(iot_tdx_query_duration_seconds_bucket[5m])))
```

```promql
iot_data_queries_abandoned
```

```promql
sum by (query, result) (rate(iot_data_queries_total[5m]))
```

先根据 query 标签区分类型。比较可见性解析、名额排队、TDengine 查询耗时和超时遗留查询。最新值重点查 Valkey 回退，原始及聚合查跨库范围与窗口。

告警标签为 `query="raw"` 时，在「日志与流水」查看 `raw`、`device_log`、`job_log`、`ota_log` 各自的 500 毫秒达标率。在「查询」的「查询结果」面板按相同类别核对请求速率。若只有设备流水变慢，检查筛选条件的命中率、同毫秒行数以及分页时探测时间边界与读取正文两次查询的耗时。

## 6. 处置

缩小重查询时间范围，限制异常来源并恢复 Valkey 或读适配器。驱动仍在执行时保留并发保护，避免提前释放名额。

恢复后分别核对三类目标桶及对应错误比例，检查遗留查询下降。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
