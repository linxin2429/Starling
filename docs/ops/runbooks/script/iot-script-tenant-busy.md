# Runbook：IotScriptTenantBusy

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptTenantBusy` |
| 所属服务 | `script` |
| 严重级别 | warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptTenantBusy
  expr: |
    sum by (pool) (increase(iot_script_rejections_total{reason="tenant_busy"}[10m])) > 0
  for: 5m
  labels:
    severity: warning
    service: script
  annotations:
    summary: "单租户脚本并发或排队超出配额"
    description: "池 {{ $labels.pool }} 近 10 分钟出现 {{ $value | humanize }} 次 tenant_busy，增长信号已持续 5 分钟。"
    runbook_url: "docs/ops/runbooks/script/iot-script-tenant-busy.md"
```

## 2. 含义

单租户脚本并发或排队超出配额。

## 3. 影响

该租户消息延后执行，超出转存上限后可能返回 6801。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (pool, reason) (increase(iot_script_rejections_total[10m]))
```

```promql
sum by (pool, reason) (rate(iot_processor_script_retry_total[5m]))
```

用每分钟限频的配额 WARN 识别租户。比较单条耗时、该租户的批量大小和其他租户的排队时间。

## 6. 处置

慢脚本由租户优化，流量剧增时限制来源或评估迁往专属池。保持隔离配额，必要时通过调用方隔离有问题的版本。

恢复后检查租户拒绝停止，转存积压下降且其他租户时延正常。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
