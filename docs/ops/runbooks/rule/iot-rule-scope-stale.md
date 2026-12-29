# Runbook · IotRuleScopeStale

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleScopeStale` |
| 所属服务 | `rule`，rule-eval 与 rule-sink 各组 |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleScopeStale
  expr: |
    max by (instance) (iot_rule_scope_lag_seconds) >= 10
  for: 30s
  labels:
    severity: critical
    service: rule
    condition: lag
  annotations:
    summary: "活动规则的数据范围长期未核验"
    description: "{{ $labels.instance }} 最老未核对范围已达 {{ $value | humanizeDuration }}，连续 30 秒至少 10 秒。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-scope-stale.md"
- alert: IotRuleScopeStale
  expr: |
    sum by (reason) (increase(iot_rule_scope_gaps_total[5m])) > 0
  labels:
    severity: critical
    service: rule
    condition: gap
  annotations:
    summary: "规则范围目录出现缺口"
    description: "目录有 {{ $labels.reason }} 缺口，近 5 分钟新增 {{ $value | humanize }} 次。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-scope-stale.md"
```

## 2. 含义

活动规则的数据范围长期未核验。规则范围目录出现缺口。初始阈值来自[领域设计](../../../design/rule.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

目录未能证明范围仍然有效，相关输入或动作将停止推进。不得沿用过期授权。变化页被截断、回退或不连续，无法据此确认授权范围。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。核对活动修订、未决意图、首次派发与核销。订阅故障只停受影响的消费组。转发故障按组查目标接管和原报告。

```promql
sum by (reason) (increase(iot_rule_catalog_blocked_total[5m]))
max by (instance) (iot_rule_scope_lag_seconds)
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule(-eval|-sink-.+)?"} | level=~"WARN|ERROR"
```

## 6. 处置

若缺口原因为 `version`，对照[第二版规则的准入与回退](../../p3-upgrade.md#54-第二版规则的准入与回退)核对各消费副本版本、`advanced_rules` 和预算。先恢复兼容副本，替换仍在持有输入的不兼容进程。确认目录代次、待办重新领取与积压下降，禁止跳过输入或直接关闭第二版读取。

摘除受影响副本的新流量，比较 device 的 head、floor 和本地活动目录位置。检查主库、分页、租户锁和索引资源，按可信快照重建后逐页重放变化。

停止依赖异常范围的决策，定位首个缺失版本与保留界。对照 device 主库完整快照和后继增量重建，再验证收缩与扩展两种变化。禁止跳页或手改目录版本。

用 DisableRule 停用相关规则，托管规则由 alarm 发起。转发用 DisableRuleSink 停用对应绑定，订阅用 PauseSubscriptionGroup 保留位置。每次切换须先复核在途义务，不能把停用当作撤销既有动作。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至规则与交付服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

首末对象段与版本和设备侧一致。所有副本最老未核对年龄低于 10 秒，撤权负例仍不可执行。

重建后的连续性与当前授权均可证明，旧代不再允许派发。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/rule.md) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
