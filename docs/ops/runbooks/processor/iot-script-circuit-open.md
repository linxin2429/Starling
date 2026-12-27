# Runbook：IotScriptCircuitOpen

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptCircuitOpen` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptCircuitOpen
  expr: |
    sum by (job, pool) (increase(iot_scriptclient_tenant_circuit_open_total{job="processor"}[10m])) > 0
    or sum by (job, pool) (increase(iot_scriptclient_suspect_total{job="processor"}[10m])) >= 5
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "processor 对脚本版本打开熔断或多次标记疑似"
    description: "{{ $labels.job }} 的 {{ $labels.pool }} 近 10 分钟发生 {{ $value | humanize }} 次租户熔断或疑似标记。优先报告熔断次数，疑似标记至少 5 次才告警。"
    runbook_url: "docs/ops/runbooks/processor/iot-script-circuit-open.md"
```

## 2. 含义

processor 对脚本版本打开熔断或多次标记疑似。

## 3. 影响

受影响版本的上行处理、应答编码或主题转换可能失败。人工干预作用于当前调用方，不会同步到另一条链路。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool) (increase(iot_scriptclient_tenant_circuit_open_total{job="processor"}[10m]))
```

```promql
sum by (pool) (increase(iot_scriptclient_suspect_total{job="processor"}[10m]))
```

```promql
sum by (pool, reason) (increase(iot_script_worker_exits_total[10m]))
```

按 WARN 中的租户、产品、脚本版本和池名核对异常。比较 script 崩溃、镜像变更与脚本发布时间。平台管理员按目标租户使用 X-Tenant-Id，读取 `GET /api/v1/products/{product_id}/processorScriptCircuit` 核对人工干预，自动熔断只从指标和日志判断。

## 6. 处置

通知租户修复脚本。明确问题版本并获得授权后，按管理接口对当前版本执行 `:open` 隔离，已修正或确认误判才执行 `:reset`。写入超时先重新读取，不盲目重试。保留操作审计。

恢复后检查新版本或探测请求能正常执行，所有相关副本已同步干预结果。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
