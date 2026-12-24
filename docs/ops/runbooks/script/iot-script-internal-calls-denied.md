# Runbook：IotScriptInternalCallsDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotScriptInternalCallsDenied` |
| 所属服务 | `script` |
| 严重级别 | warning |
| 负责人 | 数据面 script |
| 值班组 | 数据面 script |
| 看板 | 脚本执行池 script（`iot-script`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotScriptInternalCallsDenied
  expr: |
    sum by (caller, method) (increase(iot_script_internal_calls_total{result="denied"}[10m])) > 0
  labels:
    severity: warning
    service: script
  annotations:
    summary: "脚本内部服务出现调用拒绝"
    description: "{{ $labels.caller }} 调用 {{ $labels.method }} 近 10 分钟被拒 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/script/iot-script-internal-calls-denied.md"
```

## 2. 含义

脚本内部服务出现调用拒绝。

## 3. 影响

脚本执行或草稿验证可能中断，未知来源可能试图调用脚本执行能力。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-script` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (caller, method, result) (increase(iot_script_internal_calls_total[10m]))
```

核对方法对应调用方、服务身份签名及最近密钥轮换，区分 product 草稿和 processor、command 批量路径。

## 6. 处置

修正相应调用方的身份和权限配置。拒绝未知来源并通知安全值班，禁止给所有服务统一放行。

恢复后确认已授权调用成功，越权矩阵仍被拒绝。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/script.rules.yaml) · [服务设计](../../../design/script.md) · [可观测性规范](../../../standards/observability.md)
