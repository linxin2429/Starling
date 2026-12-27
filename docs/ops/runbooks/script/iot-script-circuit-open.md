# Runbook：IotScriptCircuitOpen

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptCircuitOpen` |
| 所属服务 | `script` |
| 严重级别 | warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptCircuitOpen
  expr: |
    sum by (pool) (increase(iot_script_circuit_open_total[10m])) > 0
  labels:
    severity: warning
    service: script
  annotations:
    summary: "脚本服务端熔断打开"
    description: "池 {{ $labels.pool }} 在 10 分钟内新增 {{ $value | humanize }} 次熔断，包含探测失败重新打开。"
    runbook_url: "docs/ops/runbooks/script/iot-script-circuit-open.md"
```

## 2. 含义

脚本服务端熔断打开。

## 3. 影响

同一租户、产品和版本上的执行被拒绝，其他正常脚本仍可运行。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool, reason) (increase(iot_script_rejections_total[10m]))
```

```promql
sum by (pool, reason) (increase(iot_script_exec_failures_total[10m]))
```

查 WARN 中的租户、产品、脚本版本和入口函数，比较超时、内存异常和 CPU 限流。确认是否集中于新发布版本。

超时日志的 `cpu_ms` 达到 50（编译为 100）说明脚本用满了限额。明显低于限额而 `elapsed_ms` 达到 250 时，原因不在脚本，检查容器 CPU 限流与节点负载。

## 6. 处置

通知租户修正并重新发布。服务端等待自动探测，需要长期隔离时由 processor、command 的管理入口对目标版本执行干预。

恢复后核对熔断关闭日志、对应产品新版本及逐条成功结果。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
