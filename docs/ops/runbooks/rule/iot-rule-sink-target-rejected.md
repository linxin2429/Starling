# Runbook · IotRuleSinkTargetRejected

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSinkTargetRejected` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | warning |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSinkTargetRejected
  expr: |
    sum by (stage) (increase(iot_rule_sink_dispatch_total{result="target_full"}[5m])) > 0
  labels:
    severity: warning
    service: rule
  annotations:
    summary: "单个转发目标拒绝新增工作"
    description: "{{ $labels.stage }} 阶段近 5 分钟因单目标已满而拒绝 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-sink-target-rejected.md"
```

## 2. 含义

单个转发目标拒绝新增工作。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

单个目标可能受限，同组其他健康目标仍应得到公平服务。

## 4. 严重级别与响应时限

warning 由平台值班在 30 分钟内通过 IM 确认，目标 4 小时内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
max by (unit) (iot_rule_sink_budget_ratio{scope="target"})
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

通过受权查询定位目标并检查接收方速度、单 subject 上限和断路状态。仅限制该目标的新工作。不能因共用流有余量就提高单目标额度。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。达到提醒级缓解时限仍未恢复时升级服务负责人。

## 8. 事后

目标预算和最老待办恢复，其他目标无饥饿，原拒绝项有明确业务结论。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
