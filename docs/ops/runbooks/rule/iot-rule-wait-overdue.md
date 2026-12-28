# Runbook · IotRuleWaitOverdue

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleWaitOverdue` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | warning |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleWaitOverdue
  expr: |
    max(iot_rule_pending_oldest_seconds{kind="wait"}) > 30
  for: 1m
  labels:
    severity: warning
    service: rule
  annotations:
    summary: "规则等待超过原截止仍未结论"
    description: "已连续 1 分钟出现逾期超过 30 秒的等待。最老逾期 {{ $value | humanizeDuration }}。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-wait-overdue.md"
```

## 2. 含义

规则等待超过原截止仍未结论。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

规则可能长时间不恢复，迟到信号与到期并发时还需核实原业务顺序。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
max by (kind) (iot_rule_pending_oldest_seconds{kind=~"wait|cron|signal"})
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

比对等待业务键、修订、登记回执、TIMERS 确认和恢复记录。对照原截止检查迟到输入。按原登记对账，不伪造到期，不用当前时刻重算原等待。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

原等待只有一次合法恢复或明确终止。最老逾期回落，重复信号和过期计时没有额外效果。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
