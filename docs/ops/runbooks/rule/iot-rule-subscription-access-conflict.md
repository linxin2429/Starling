# Runbook · IotRuleSubscriptionAccessConflict

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSubscriptionAccessConflict` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | warning |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 安全值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSubscriptionAccessConflict
  expr: |
    sum by (operation,result) (increase(iot_rule_sub_requests_total{operation=~"ticket|connect",result=~"denied|conflict"}[5m])) > 0
    or sum by (result) (increase(iot_rule_sub_receipts_total{result="denied"}[5m])) > 0
  labels:
    severity: warning
    service: rule
    team: security
  annotations:
    summary: "订阅票据或回执授权异常"
    description: "过去 5 分钟订阅授权 {{ $labels.result }} 次数为 {{ $value | humanize }}，核实主体和票据复用。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-subscription-access-conflict.md"
```

## 2. 含义

订阅票据或回执授权异常。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

跨主体票据、重放或已失效的连接可能试图推进位置。普通断线单独统计。

## 4. 严重级别与响应时限

warning 由安全值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
sum by (operation,result) (increase(iot_rule_sub_requests_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

隔离异常会话，按审计核对签票主体、消费主体、授权范围、租约和失效时间。不得导出票据。若出现非本人读取或位置推进，立即撤权并通知安全值班。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

立即通知安全负责人和仓库所有者，隔离异常访问并保全脱敏审计。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

重复票据与越权回执被拒且没有推进，重新申请的合法票据只能使用一次。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
