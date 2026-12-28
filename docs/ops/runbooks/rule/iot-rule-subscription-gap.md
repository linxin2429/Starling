# Runbook · IotRuleSubscriptionGap

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSubscriptionGap` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSubscriptionGap
  expr: |
    max(iot_rule_sub_index_oldest_seconds) > 60
    or sum by (reason) (increase(iot_rule_sub_gaps_total[5m])) > 0
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "订阅位置未及时对齐或发现缺口"
    description: "最老未对齐秒数或近 5 分钟新增 {{ $labels.reason }} 缺口数为 {{ $value | humanize }}。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-subscription-gap.md"
```

## 2. 含义

订阅位置未及时对齐或发现缺口。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

订阅位置可能无法从原保留头连续恢复。流占用接近上限是 Limits 的正常现象，需要核实实际位置。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
stream:iot_mq_first_sequence:max{stream_name="SUB"}
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

先核实 SUB 的创建代、首末序号、保留调整与索引水位。冻结相关位置的确认推进。按原发布和索引恢复，真实淘汰需向订阅者报告缺口，不能跳到末尾。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

最新位置在 60 秒内对齐。历史缺口对调用者可见，重连从已确认的连续位置开始。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
