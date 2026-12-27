# Runbook：IotPushInvalidMessages

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotPushInvalidMessages` |
| 所属服务 | `push` |
| 严重级别 | warning |
| 负责人 | 数据面 push |
| 值班组 | 数据面 push |
| 看板 | 实时订阅 push（`iot-push`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotPushInvalidMessages
  expr: |
    sum by (type) (increase(iot_push_messages_total{result="invalid"}[10m])) > 0
  labels:
    severity: warning
    service: push
  annotations:
    summary: "实时通道出现非法消息"
    description: "{{ $labels.type }} 近 10 分钟检测到 {{ $value | humanize }} 条无效消息。"
    runbook_url: "docs/ops/runbooks/push/iot-push-invalid-messages.md"
```

## 2. 含义

实时通道出现非法消息。

## 3. 影响

非法更新被丢弃，可能因上游契约偏差或非预期发布造成状态缺口。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-push` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (type, result) (increase(iot_push_messages_total[10m]))
```

按类型追查发布服务与版本。核对 subject、CloudEvents 事件类型和载荷租户的一致性，检查是否存在非预期 NATS 发布权限。

## 6. 处置

修正生产方编码或收回异常权限。疑似伪造立即通知安全值班，保持消费端严格校验，提示受影响用户补读。

恢复后核对同类型正常更新被匹配，invalid 无新增。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/push.rules.yaml) · [服务设计](../../../design/push.md) · [可观测性规范](../../../standards/observability.md)
