# Runbook · IotRuleSinkDispatchStalled

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSinkDispatchStalled` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSinkDispatchStalled
  expr: |
    sum by (stage) (increase(iot_rule_sink_dispatch_total{result="stream_full"}[5m])) > 0
    or max by (stage) (iot_rule_sink_dispatch_oldest_seconds{stage="publish"}) >= 10
    or max by (stage) (iot_rule_sink_dispatch_oldest_seconds{stage="takeover"}) > 60
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "转发流已满或交接超时"
    description: "{{ $labels.stage }} 出现流满，或发布等待至少 10 秒、接管超过 60 秒，当前计数或秒数为 {{ $value | humanize }}。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-sink-dispatch-stalled.md"
```

## 2. 含义

转发流已满或交接超时。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

原转发已提交，尚未确认发布或下游工作。PubAck 只能证明指针进入总线。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
sum by (stage,result) (increase(iot_rule_sink_dispatch_total[5m]))
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

需要补偿时按[受控修复](../../p3-sink-repair.md)核对原指针和审批，禁止裸重放。

按组查 SINK 流容量和发布错误、单目标额度、消费状态与 PG 接管。按原意图对账，优先修复原组接管。禁止将一次发布超时直接补为新动作。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

无新增流满，发布和接管均在时限内。抽查最老记录已有同一意图的接管及报告。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
