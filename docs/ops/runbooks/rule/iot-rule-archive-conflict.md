# Runbook · IotRuleArchiveConflict

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleArchiveConflict` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleArchiveConflict
  expr: |
    sum(increase(iot_rule_archive_checks_total{result="conflict"}[5m])) > 0
    or max(iot_rule_archive_gaps) > 0
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "规则执行摘要冲突或存在未修复缺口"
    description: "近期冲突或待修复的 GAP 数为 {{ $value | humanize }}。禁止覆盖和重跑业务。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-archive-conflict.md"
```

## 2. 含义

规则执行摘要冲突或存在未修复缺口。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

原执行证据与归档不一致，或超过核销合同后留下缺口，相关查询需要标注覆盖范围。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
max by (instance) (iot_rule_archive_gaps)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

隔离原记录和定位，核对原始字节摘要、写入权限、时间和修订。冲突不可补发或覆盖。超过 30 天停止自动补偿，登记 GAP、覆盖范围和审计，迟到修复另附证据。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

无新增冲突，旧项逐条有 MATCH 或保留审计可查的缺口。未恢复的区间仍明确标注，业务副作用数量不变。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
