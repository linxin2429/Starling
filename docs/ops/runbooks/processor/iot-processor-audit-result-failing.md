# Runbook：IotProcessorAuditResultFailing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotProcessorAuditResultFailing` |
| 所属服务 | `processor` |
| 严重级别 | warning |
| 负责人 | 数据面 processor |
| 值班组 | 数据面 processor |
| 看板 | 上行处理 processor（`iot-processor`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotProcessorAuditResultFailing
  expr: |
    sum(increase(iot_processor_audit_result_failures_total[10m])) > 0
  labels:
    severity: warning
    service: processor
  annotations:
    summary: "脚本人工干预结果审计写入失败"
    description: "10 分钟内 {{ $value | humanize }} 次操作执行后未能写入结果审计。"
    runbook_url: "docs/ops/runbooks/processor/iot-processor-audit-result-failing.md"
```

## 2. 含义

脚本人工干预结果审计写入失败。

## 3. 影响

熔断干预可能已执行，审计中仅保留已请求记录。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-processor` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance) (increase(iot_processor_audit_result_failures_total[10m]))
```

从 ERROR 提取 request_id，对照已请求记录和 GET 返回的当前人工干预，核对租户、产品、版本与操作时间。

## 6. 处置

恢复审计发布通道，逐项把可确认的结果及证据记入受控工单。未知结果提交安全值班核查，禁止通过重复写入伪造缺失的审计。

恢复后确认新操作具备完整的请求、结果两类审计。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/processor.rules.yaml) · [服务设计](../../../design/processor.md) · [可观测性规范](../../../standards/observability.md)
