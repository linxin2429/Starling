# Runbook：IotCommandApiAvailabilityBudgetBurn

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandApiAvailabilityBudgetBurn` |
| 所属服务 | `command` |
| 严重级别 | critical / warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | api-availability（99.9%） |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandApiAvailabilityBudgetBurn
  expr: |
    (service:command_api_availability:ratio_rate1h > (14.4 * 0.001)
      and service:command_api_availability:ratio_rate5m > (14.4 * 0.001))
    or
    (service:command_api_availability:ratio_rate6h > (6 * 0.001)
      and service:command_api_availability:ratio_rate30m > (6 * 0.001))
  labels:
    severity: critical
    service: command
  annotations:
    summary: "指令北向接口可用性预算超标"
    description: "30 天预算消耗速率在 1h/5m 超过 14.4 倍或 6h/30m 超过 6 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/command/iot-command-api-availability-budget-burn.md"

- alert: IotCommandApiAvailabilityBudgetBurn
  expr: |
    (service:command_api_availability:ratio_rate1d > (3 * 0.001)
      and service:command_api_availability:ratio_rate2h > (3 * 0.001))
    or
    (service:command_api_availability:ratio_rate3d > (1 * 0.001)
      and service:command_api_availability:ratio_rate6h > (1 * 0.001))
  labels:
    severity: warning
    service: command
  annotations:
    summary: "指令北向接口可用性预算超标"
    description: "30 天预算消耗速率在 1d/2h 超过 3 倍或 3d/6h 超过 1 倍，长窗口错误比例 {{ $value | humanizePercentage }}。"
    runbook_url: "docs/ops/runbooks/command/iot-command-api-availability-budget-burn.md"
```

## 2. 含义

指令北向接口可用性预算超标。30 天预算以成功目标的补集计算。核对两个窗口是否同时超标，低流量时还应检查实际请求数。

## 3. 影响

新建、查询、取消、广播或脚本干预可能失败，已有指令仍可能继续投递。

## 4. 严重级别与响应时限

- critical 级须在 5 分钟内确认，30 分钟内缓解。电话或即时通知服务负责人。
- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (grpc_method, grpc_code) (rate(grpc_server_handled_total{grpc_service=~"iot[.]command[.]v1[.](CommandService|BroadcastService|CommandScriptCircuitService)"}[5m]))
```

```promql
sum by (reason) (increase(iot_command_failures_total[10m]))
```

```promql
sum by (trigger, result) (rate(iot_command_dispatch_total[5m]))
```

按方法和错误码核对平台失败，排除设备超时与过宽列表条件。对照 command.dispatch、PG、产品解析和脚本调用，确认失败发生在落库前还是之后。

## 6. 处置

修复异常依赖，保留已经受理的指令。客户端按既有幂等约定及指令状态决定是否重试，避免重复执行。

恢复后核查北向新建与查询成功、已受理指令可继续终结。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
