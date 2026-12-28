# Runbook · IotRuleDispatchSlow

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleDispatchSlow` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | warning |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleDispatchSlow
  expr: |
    histogram_quantile(0.99, sum by (le,kind) (rate(iot_rule_first_dispatch_seconds_bucket[5m]))) > 2
  labels:
    severity: warning
    service: rule
  annotations:
    summary: "规则从就绪到首次派发变慢"
    description: "{{ $labels.kind }} 的 5 分钟 P99 为 {{ $value | humanizeDuration }}，超过 2 秒。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-dispatch-slow.md"
```

## 2. 含义

规则从就绪到首次派发变慢。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

从就绪到首次派发的延迟已偏离目标。直方图只反映已有测量，需另看首次结算和最老未决。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
sum by (kind,result) (rate(iot_rule_first_dispatch_seconds_count[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

暂停新增规则放量，核查授权服务、动作池、组预算、调度租约和下游接管。先隔离单一热点，保留恢复工作资源并确认 P2 基线。不得重置未决或将超时从分母剔除。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

连续两窗 P99 达标，剔除主动等待，未开始的逾期意图也已计入失败，存量没有继续增加。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
