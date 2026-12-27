# Runbook：IotScriptSourceUnavailable

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptSourceUnavailable` |
| 所属服务 | `script` |
| 严重级别 | warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptSourceUnavailable
  expr: |
    sum by (pool) (rate(iot_script_source_loads_total{result="error"}[5m])) > 0
  for: 5m
  labels:
    severity: warning
    service: script
  annotations:
    summary: "脚本源码回源连续失败"
    description: "池 {{ $labels.pool }} 回源错误已持续 5 分钟，近 5 分钟每秒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/script/iot-script-source-unavailable.md"
```

## 2. 含义

脚本源码回源连续失败。

## 3. 影响

未命中缓存的发布脚本无法执行，同池缓存中的版本可能不受影响。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool, result) (increase(iot_script_source_loads_total[10m]))
```

```promql
sum by (grpc_code) (rate(grpc_server_handled_total{grpc_service="iot.product.v1.InternalService",grpc_method="ResolveProductScript"}[5m]))
```

查 script.LoadSource 的 gRPC 状态。比较 product 是否可用、服务令牌与调用方白名单是否刚发生变更。区分 not_found 和平台回源失败。

## 6. 处置

恢复 product 及最小权限调用配置。保留有缓存的副本，待回源成功后再逐个滚动发布。

恢复后确认 loaded 有新增且 error 不再增加，并抽查一个未缓存版本。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
