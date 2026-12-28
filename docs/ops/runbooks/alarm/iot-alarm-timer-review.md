# Runbook · IotAlarmTimerReview

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotAlarmTimerReview` |
| 所属服务 | `alarm` |
| 严重级别 | critical |
| 负责人 | 告警服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)，UID `iot-alarm`，面板「5 分钟新增计时人工复核」 |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列验证通过。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotAlarmTimerReview
  expr: |
    sum by (kind) (
      (iot_alarm_timer_total{kind=~"escalate|bucket",result="error"} > 0
        and on (job, instance) (
          time() - process_start_time_seconds >= 0 and time() - process_start_time_seconds < 300
        ))
      or increase(iot_alarm_timer_total{kind=~"escalate|bucket",result="error"}[5m])
    ) > 0
  labels:
    severity: critical
    service: alarm
  annotations:
    summary: "告警计时意图进入人工复核"
    description: "近 5 分钟约有 {{ $value | humanize }} 个 {{ $labels.kind }} 计时意图转入 REVIEW。核对原始到期证据。"
    runbook_url: "docs/ops/runbooks/alarm/iot-alarm-timer-review.md"
```

## 2. 含义

alarm 提交 `alarm_timer.state=REVIEW` 后，以 `result="error"` 计入人工复核。指标 `kind="escalate"` 对应升级定时器 `escalation`，`kind="bucket"` 对应风暴桶定时器 `storm`。临时查单失败、迟到提示、等待核实的 `VERIFY`、已完成和已取消的意图不触发本告警。

监测最近 5 分钟的新增事件。启动不足 5 分钟的进程若首轮抓取已经出现正数，直接使用本进程计数。一次隔离就触发告警。增量归零只说明窗口内未再观测到新事件，原隔离项仍须逐项核实。

## 3. 影响

对应的升级或风暴桶封闭可能停止，晚到的提示也不会自动解除 `REVIEW`。已进入复核的工作可从[最老待办](iot-alarm-dispatch-stalled.md)中消失，须单独跟踪。

## 4. 严重级别与响应时限

平台值班 5 分钟内确认，目标 30 分钟内缓解。

## 5. 排查步骤

1. 比较两类计时意图、抓取时刻和发布版本。按告警时间窗用受控审计查询定位 `timer.resolve` 处理的状态、代次与原因。核对属于同一租户的 `alarm_timer` 记录。
2. 核实 `scheduler.GetTimer` 的权威状态与保留范围。检查租户、类型、键、版本、原 UTC 计划时刻和空载荷摘要。一一比对已登记的 `fire_id`、权威查询结果与原始到期提示，区分记录缺失、撤销冲突和字段不符。
3. 升级按实例、阶段核对确认和清除；风暴桶按原桶核对成员、封闭时间、已提交组与在途通知。收件人、原文和凭据不得写入工单。

```promql
sum by (instance, kind) (iot_alarm_timer_total{kind=~"escalate|bucket",result="error"})
```

## 6. 处置

- 先恢复 scheduler 查询和 TIMERS 消费，保留冲突记录及原代次。权威结束记录可能已在 24 小时后清理，缺失本身不能证明从未执行。单独转交人工复核，避免再次写出相同通知。
- 合法补偿必须有同一不可变意图的权威 `FIRED`、非空 `fire_id` 和已到期证明。复核当前阶段、撤销、已处理标记、静默、抑制和范围资格，保留原始审计。审批完成前维持 `REVIEW`。
- 禁止手工改写 `state`、重建新代计时、仅凭本地时间强行升级或封桶、伪造唤醒或重发已提交组。没有完整证据时明确标记受影响的实例或桶，保持隔离。

## 7. 升级路径

立即联络告警和调度值班；涉及通知已写出但未核实时同步 notify 负责人。关键告警升级受阻时按现有值班渠道人工通报。15 分钟内无法核清时升级平台负责人。

## 8. 事后

逐条确认复核结论与原依据。核对同一阶段、同一桶成员没有重复通知，已确认或清除的实例没有被错误升级。持续观察新增复核数和计时待办至少 30 分钟。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [升级和定时器](../../../design/alarm.md#65-升级和定时器) · [漏发检测和补偿](../../../design/p3-scheduler.md#72-业务去重漏发检测和补偿) · [实际规则](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)
