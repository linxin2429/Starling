# Runbook · IotRuleDeadLetter

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleDeadLetter` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleDeadLetter
  expr: |
    max(iot_mq_outbox_dead_records{svc=~"rule|rule-eval"}) > 0
    or sum by (consumer,reason) (increase(iot_mq_dlq_messages_total{consumer=~"rule-.+"}[5m])) > 0
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "规则出现隔离事务消息或新死信"
    description: "规则隔离行数或 5 分钟新增死信为 {{ $value | humanize }}，核对失败分类与原意图。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-dead-letter.md"
```

## 2. 含义

规则出现隔离事务消息或新死信。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

决策、动作和执行摘要的部分工作停止自动推进。直接重放可能引入第二次外部效果。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
sum by (consumer,reason) (increase(iot_mq_dlq_messages_total{consumer=~"rule-.+"}[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

按业务查询和审计区分持久隔离与 DLQ，查原 mid、摘要、版本、授权、已接管阶段和错误分类。隔离行仅在原因消除且审批通过后依原记录恢复。死信先登记处置结论，禁止整批裸重放。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

所有旧项均已对账，隔离存量清零或有隔离审批。5 分钟不再新增死信，业务效果无重复。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
