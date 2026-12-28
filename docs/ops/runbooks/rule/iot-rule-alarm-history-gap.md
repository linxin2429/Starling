# Runbook · IotRuleAlarmHistoryGap

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleAlarmHistoryGap` |
| 所属服务 | `rule-eval` |
| 严重级别 | critical |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule`，面板「5 分钟新增告警变更历史断档」 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列验证通过。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleAlarmHistoryGap
  expr: |
    sum by (reason) (
      (iot_rule_catalog_blocked_total{reason="ALARM_HISTORY_GAP"} > 0
        and on (job, instance) (
          time() - process_start_time_seconds >= 0 and time() - process_start_time_seconds < 300
        ))
      or increase(iot_rule_catalog_blocked_total{reason="ALARM_HISTORY_GAP"}[5m])
    ) > 0
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "规则服务无法取得连续的告警变更历史"
    description: "近 5 分钟观测到约 {{ $value | humanize }} 次告警变更历史断档。检查连续水位与保留下界，禁止跳号。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-alarm-history-gap.md"
```

## 2. 含义

受影响租户尚需处理 `applied_seq + 1`，但 `alarm.ListInstanceChanges` 返回的 `earliest_seq` 已越过这一位置，或 `last_seq` 小于已处理序号。后者说明告警库回退。规则服务把告警回流停在最后可证实的序号。

监测最近 5 分钟的新增事件。启动不足 5 分钟的进程若首轮抓取已经出现正数，直接使用本进程计数。一次隔离就触发告警。增量归零只说明窗口内未再观测到新事件，原隔离项仍须逐项核实。

## 3. 影响

该租户依赖告警变化的规则可能停止触发。后续实例仍可变化，原告警信号和通知也可能继续正常流转。与 [alarm 侧的信号缺号](../alarm/iot-alarm-signal-gap.md) 分开排查。

## 4. 严重级别与响应时限

平台值班 5 分钟内确认，目标 30 分钟内缓解。

## 5. 排查步骤

1. 在看板核对时间窗、版本、抓取与服务重启。用以下表达式定位报告副本，调查期间通过已授权的租户上下文核实业务明细。
2. 在 rule 的租户只读事务核实 `rule_alarm_progress.blocked`、`applied_seq` 和 `through_seq`，记录缺失首项以及 `rule_alarm_change` 中已接管但未应用的最小序号。核对 `rule-alarm` 消费者、死信、服务停机区间和恢复时间线。
3. 由 alarm 负责人核对 `alarm_instance_change` 的连续性、保留边界与最近清理记录。正常保留期为 30 天。核对授权回查结果中的 `earliest_seq`、`last_seq` 与固定的 `through_seq`，排除主库回退或片段恢复。

```promql
sum by (instance) (iot_rule_catalog_blocked_total{reason="ALARM_HISTORY_GAP"})
```

## 6. 处置

- 保留受影响租户的隔离标记和已应用水位，防止未核实的历史生成新动作。避免扩大到其他租户、设备触发或已经接管的通知。
- 按[隔离恢复步骤](../../p3-upgrade.md#72-需要还原存储时)从可信备份核实原始流水。逐条比对原始 `DomainEvent` 的事件 ID、连续序号、修订、时间和摘要。保全已接管与已应用两种记录，防止重复执行。恢复须覆盖原始缺口到已固定的回查上界。
- 禁止重置水位、手工清除 `blocked`、由当前实例状态生成历史、投递新事件替代原文或重新启用规则绕过缺口。原始流水无法证明时保持隔离，在工单记录确切缺失区间和业务影响。

## 7. 升级路径

立即联络规则和告警服务负责人。涉及历史清理、备份回退或时间线差异时同步存储值班。15 分钟内无法界定缺口或存在重复交付风险时升级至架构负责人。

## 8. 事后

核验连续前缀从原序号单调推进，抽查原 `occur_time` 对应的版本、当前授权和动作期限。同一变化只能提交一次决定，过期动作不补发。监测 30 分钟，保留经过脱敏的时间窗、缺失数量、处理范围和批准记录。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [告警回流连续性](../../../design/rule.md#68-托管告警信号顺序和反馈) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
