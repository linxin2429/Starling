# Runbook · IotRuleSinkNoSubscribers

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSinkNoSubscribers` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | warning |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSinkNoSubscribers
  expr: |
    sum by (protocol) (increase(iot_rule_sink_attempts_total{protocol="mqtt",result="no_subscribers"}[5m])) > 0
  labels:
    severity: warning
    service: rule
  annotations:
    summary: "MQTT 转发已接收但没有匹配的订阅者"
    description: "{{ $labels.protocol }} 在过去 5 分钟新增 {{ $value | humanize }} 次 PUBACK 0x10。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-sink-no-subscribers.md"
```

## 2. 含义

MQTT 转发已接收但没有匹配的订阅者。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

对端代理以 MQTT 5 PUBACK 0x10 接收了发布，但当时没有匹配订阅。已交付到代理，无法承诺业务系统收到。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

查转发目标、发布主题、当前修订与代理侧订阅计数。请目标负责人核对订阅过滤器、共享订阅组、会话过期和 ACL。

```promql
sum by (protocol,stage) (rate(iot_rule_sink_duration_seconds_count[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

保留本次已接收结果，不对原消息自动重发。与目标方恢复订阅，使用经批准的一条全新测试消息核对代理接收与业务消费。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

确认订阅者恢复且新的 PUBACK 0x10 计数不再增长。单独评估此前未被订阅的消息范围和业务补偿。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
