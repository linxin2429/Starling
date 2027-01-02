# 规则与交付值班入口

在 [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)（UID `iot-rule`）选择告警所属集群。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。 在 [P3 总览](http://127.0.0.1:3000/d/iot-p3) 比较上游、下游和最近发布。

本地默认角色为 rule-eval 与 rule-sink 各组。检查管理端口，变更端口时以当前发布清单为准。

```bash
for port in 19130 19131; do
  curl --fail --silent --show-error "http://127.0.0.1:$port/readyz"
done
```

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 处置边界

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

critical 在 5 分钟内确认，目标 30 分钟内缓解。warning 在 30 分钟内确认，目标 4 小时内缓解。跨服务丢失风险立即升级，疑似越权或敏感信息泄露同时通知安全负责人和仓库所有者。恢复后至少观察 30 分钟。

## 告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [rule.rules.yaml](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)。预算按 [Sloth 规格](../../../../deploy/observability/slo/rule.yaml) 分别结算。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotRuleOutboxStalled](iot-rule-outbox-stalled.md) | critical | 平台值班 | 规则事务消息超过一分钟未发布 |
| [IotRulePartitionMissing](iot-rule-partition-missing.md) | warning | 平台值班 | 规则库的完整未来月分区不足 |
| [IotRuleDeadLetter](iot-rule-dead-letter.md) | critical | 平台值班 | 规则出现隔离事务消息或新死信 |
| [IotRuleScopeStale](iot-rule-scope-stale.md) | critical | 平台值班 | 活动规则的数据范围长期未核验或规则范围目录出现缺口 |
| [IotRuleAlarmHistoryGap](iot-rule-alarm-history-gap.md) | critical | 平台值班 | 规则服务无法取得连续的告警变更历史 |
| [IotRuleSourceGap](iot-rule-source-gap.md) | critical / warning | 平台值班 | 规则服务漏掉上报，受影响的窗口重新计时 |
| [IotRuleSourceSealed](iot-rule-source-sealed.md) | critical | 平台值班 | 规则来源已封存，处理结果不能登记 |
| [IotRuleDecisionSlow](iot-rule-decision-slow.md) | warning | 平台值班 | 规则从接收到首个决定变慢 |
| [IotRuleDispatchSlow](iot-rule-dispatch-slow.md) | warning | 平台值班 | 规则从就绪到首次派发变慢 |
| [IotRuleWaitOverdue](iot-rule-wait-overdue.md) | warning | 平台值班 | 规则等待超过原截止仍未结论 |
| [IotRuleTimerProofExpired](iot-rule-timer-proof-expired.md) | critical | 平台值班 | 规则等待缺少到期证据并已阻断 |
| [IotRuleDeliveryUncertain](iot-rule-delivery-uncertain.md) | critical | 平台值班 | 规则动作的外部效果无法确认 |
| [IotRuleCleanupBehind](iot-rule-cleanup-behind.md) | warning | 平台值班 | 规则过期可删工作持续增加 |
| [IotRuleArchiveUnverified](iot-rule-archive-unverified.md) | warning | 平台值班 | 规则执行摘要核销落后 |
| [IotRuleArchiveConflict](iot-rule-archive-conflict.md) | critical | 平台值班 | 规则执行摘要冲突或存在未修复缺口 |
| [IotRuleSinkDispatchStalled](iot-rule-sink-dispatch-stalled.md) | critical | 平台值班 | 转发流已满或交接超时 |
| [IotRuleSinkTargetRejected](iot-rule-sink-target-rejected.md) | warning | 平台值班 | 单个转发目标拒绝新增工作 |
| [IotRuleSinkBudgetHigh](iot-rule-sink-budget-high.md) | warning | 平台值班 | 转发资源占用接近上限 |
| [IotRuleSinkNoSubscribers](iot-rule-sink-no-subscribers.md) | warning | 平台值班 | MQTT 转发已接收但没有匹配的订阅者 |
| [IotRuleSinkUnknown](iot-rule-sink-unknown.md) | warning | 平台值班 | 转发出现结果未知的真实尝试 |
| [IotRuleSinkAuthorizationDenied](iot-rule-sink-authorization-denied.md) | warning | 安全值班 | 转发即时授权被拒 |
| [IotRuleSubscriptionGap](iot-rule-subscription-gap.md) | critical | 平台值班 | 订阅位置未及时对齐或发现缺口 |
| [IotRuleSubscriptionAccessConflict](iot-rule-subscription-access-conflict.md) | warning | 安全值班 | 订阅票据或回执授权异常 |
| [IotRuleAvailabilityBudgetBurn](iot-rule-availability-budget-burn.md) | critical / warning | 平台值班 | 规则公开接口可用性的错误预算消耗过快 |
| [IotRuleDecisionBudgetBurn](iot-rule-decision-budget-burn.md) | critical / warning | 平台值班 | 规则首个决定在 500 毫秒内完成的错误预算消耗过快 |
| [IotRuleDispatchBudgetBurn](iot-rule-dispatch-budget-burn.md) | critical / warning | 平台值班 | 规则就绪意图在 2 秒内首次派发的错误预算消耗过快 |
| [IotRuleSubscriptionIndexBudgetBurn](iot-rule-subscription-index-budget-burn.md) | critical / warning | 平台值班 | 订阅位置在发布确认后 2 秒内可见的错误预算消耗过快 |
