# Runbook：IotScriptLatencyBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptLatencyBudgetBurn` |
| 所属服务 | `script` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | latency（99%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptLatencyBudgetBurn
  expr: |
    (service:script_latency:ratio_rate1h > (14.4 * 0.01)
      and service:script_latency:ratio_rate5m > (14.4 * 0.01))
    or
    (service:script_latency:ratio_rate6h > (6 * 0.01)
      and service:script_latency:ratio_rate30m > (6 * 0.01))
  labels:
    severity: critical
    service: script
  annotations:
    summary: "批量脚本调用 250 毫秒时延预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/script/iot-script-latency-budget-burn.md"

- alert: IotScriptLatencyBudgetBurn
  expr: |
    (service:script_latency:ratio_rate1d > (3 * 0.01)
      and service:script_latency:ratio_rate2h > (3 * 0.01))
    or
    (service:script_latency:ratio_rate3d > (1 * 0.01)
      and service:script_latency:ratio_rate6h > (1 * 0.01))
  labels:
    severity: warning
    service: script
  annotations:
    summary: "批量脚本调用 250 毫秒时延预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/script/iot-script-latency-budget-burn.md"
```

## 2. 含义

批量脚本调用 250 毫秒时延预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

编码、解码或自定义 Topic 转换变慢，可能拖慢上行确认与指令发送。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
histogram_quantile(0.99, sum by (le, grpc_method) (rate(grpc_server_handling_seconds_bucket{grpc_service="iot.script.v1.InternalService", grpc_method=~"DecodeRaw|EncodeRaw|TransformPayload"}[5m])))
```

```promql
histogram_quantile(0.99, sum by (le, pool) (rate(iot_script_queue_wait_seconds_bucket[5m])))
```

```promql
histogram_quantile(0.99, sum by (le, pool) (rate(iot_script_exec_duration_seconds_bucket[5m])))
```

比较等待槽位与子进程内执行时间。用 script.Execute 核对批量大小，按池检查 CPU 限流、并发和回源次数。草稿调用不计入此项。

## 6. 处置

排队为主时扩充对应池容量。单个版本拖慢批次时通过调用方隔离该版本并联系租户，避免放宽执行预算。

恢复后确认三种批量方法的 250 毫秒桶占比和排队耗时已恢复。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
