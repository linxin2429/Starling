# Runbook · IotRuleArchiveUnverified

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleArchiveUnverified` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | warning |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleArchiveUnverified
  expr: |
    max(iot_rule_pending_oldest_seconds{kind="archive"}) > 600
    or max(iot_rule_archive_pending_bytes / (iot_rule_archive_reserved_bytes > 0)) >= 0.70
  labels:
    severity: warning
    service: rule
  annotations:
    summary: "规则执行摘要核销落后"
    description: "最老未核销秒数或待核销字节预算占比为 {{ $value | humanize }}，限制新增准入。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-archive-unverified.md"
```

## 2. 含义

规则执行摘要核销落后。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

原决定已经提交，TDengine 归档仍缺少逐条验证。持续积压会挤占独立正文额度。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
sum by (result) (increase(iot_rule_archive_checks_total[10m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

先核实原 PubAck、RULE_EXEC 积压、写端、查询权限和合批预算。达到 70% 限制准入，85% 禁止扩大输入，95% 暂停对应输入。仅在最近确认严格超过 10 分钟且再次得到明确缺失时按原字节限速补发。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

只有 MATCH 释放对应正文。未明和冲突继续保留，最老未核销不超 10 分钟，预算回到 70% 以下。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
