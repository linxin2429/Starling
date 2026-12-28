# Runbook · IotRuleSinkAuthorizationDenied

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSinkAuthorizationDenied` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | warning |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 安全值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSinkAuthorizationDenied
  expr: |
    sum(increase(iot_rule_sink_authorization_total{result="denied"}[5m])) > 0
  labels:
    severity: warning
    service: rule
    team: security
  annotations:
    summary: "转发即时授权被拒"
    description: "5 分钟内有 {{ $value | humanize }} 个转发尝试不再满足授权。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-sink-authorization-denied.md"
```

## 2. 含义

转发即时授权被拒。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

撤权、目标或凭据变化可能使原发布修订不再有效。拒绝本身是保护行为。

## 4. 严重级别与响应时限

warning 由安全值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
sum by (result) (increase(iot_rule_sink_authorization_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

核对原批准清单、生效撤权、目标组与凭据代次。对照出口日志确认拒绝后没有连接或写出。如有越权，立即隔离该单元并停止材料签发。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

立即通知安全负责人和仓库所有者，隔离异常访问并保全脱敏审计。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

拒绝项与授权记录一致，撤权后无写出。获准的目标只沿批准版本访问。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
