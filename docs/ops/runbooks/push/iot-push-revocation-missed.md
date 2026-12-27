# Runbook：IotPushRevocationMissed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushRevocationMissed` |
| 所属服务 | `push` |
| 严重级别 | warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushRevocationMissed
  expr: |
    sum by (instance) (increase(iot_iamclient_broadcast_resets_total{service="push", subject=~"dom[.]iam[.](token[.]revoked|tenant[.]disabled)"}[5m])) > 0
    or sum by (instance) (increase(iot_push_revocation_evictions_total[5m])) > 0
  labels:
    severity: warning
    service: push
  annotations:
    summary: "push 可能漏掉吊销或租户停用"
    description: "{{ $labels.instance }} 近 5 分钟发生 {{ $value | humanize }} 次相关广播重置或提前淘汰。两者同时发生时优先报告重置次数。"
    runbook_url: "docs/ops/runbooks/push/iot-push-revocation-missed.md"
```

## 2. 含义

push 可能漏掉吊销或租户停用。

## 3. 影响

漏掉的旧令牌最晚在到期时失效，最长 15 分钟。广播恢复后不会自动补齐断线期间的事件。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (instance, subject, reason) (increase(iot_iamclient_broadcast_resets_total{service="push", subject=~"dom[.]iam[.](token[.]revoked|tenant[.]disabled)"}[5m]))
```

```promql
sum by (instance) (increase(iot_push_revocation_evictions_total[5m]))
```

```promql
iot_push_revocation_records
```

按实例核对重置原因和淘汰量，结合 iam 审计确定窗口内的会话吊销、租户停用与角色变化。权限变更广播单独重置不触发本规则。

## 6. 处置

立即通知安全值班，恢复 NATS，保留现有吊销记录。需要立即切断时，按应急授权关闭全部 push 实例及接入并保持至少 15 分钟，确认旧令牌已到期再逐步恢复。仅摘除就绪不会断开已有连接。

恢复后用受控会话验证吊销和停用在所有副本生效，旧令牌不能重连。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
