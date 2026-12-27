# Runbook：IotScriptOverloaded

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptOverloaded` |
| 所属服务 | `script` |
| 严重级别 | warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptOverloaded
  expr: |
    sum by (pool) (rate(iot_script_rejections_total{reason="overloaded"}[5m])) > 0
  for: 2m
  labels:
    severity: warning
    service: script
  annotations:
    summary: "脚本执行池连续过载"
    description: "池 {{ $labels.pool }} 的拒绝速率持续 2 分钟高于零，近 5 分钟每秒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/script/iot-script-overloaded.md"
```

## 2. 含义

脚本执行池连续过载。

## 3. 影响

多个租户可能同时转存上行，调用方脚本池熔断可能打开。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
iot_script_worker_busy / (iot_script_worker_slots > 0)
```

```promql
histogram_quantile(0.99, sum by (le, pool) (rate(iot_script_queue_wait_seconds_bucket[5m])))
```

```promql
sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{container="script"}[5m])) / (sum by (pod) (rate(container_cpu_cfs_periods_total{container="script"}[5m])) > 0)
```

比较占用率、排队和 cAdvisor CPU 限流。确认副本准入、子进程启动失败和执行预算的先后顺序。无容器指标时查工作负载的 CPU 统计。

## 6. 处置

按受影响池扩充副本并核对 CPU 资源。若工作进程无法启动，优先修复启动原因，禁止移除并发保护。

恢复后确认有空闲槽位、拒绝速率归零且转存速度回落。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
