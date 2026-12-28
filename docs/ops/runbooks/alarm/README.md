# 告警值班入口

在 [IoT 平台 / 告警实例、升级与值班 alarm](http://127.0.0.1:3000/d/iot-alarm)（UID `iot-alarm`）选择告警所属集群。分别核对持久接管、实际生效、实例变更、值班路由和回证。按信号序号追查，禁止根据通知数反推实例数。 在 [P3 总览](http://127.0.0.1:3000/d/iot-p3) 比较上游、下游和最近发布。

本地默认角色为 alarm。检查管理端口，变更端口时以当前发布清单为准。

```bash
for port in 19132; do
  curl --fail --silent --show-error "http://127.0.0.1:$port/readyz"
done
```

```logql
{service_name=~"alarm"} | level=~"WARN|ERROR"
```

## 处置边界

先冻结新发布。经告警负责人批准用 DisableAlarmPolicy 停用单项新判断。保留原实例查询、交接、回执和审计，已发效果单独处置。

critical 在 5 分钟内确认，目标 30 分钟内缓解。warning 在 30 分钟内确认，目标 4 小时内缓解。跨服务丢失风险立即升级，疑似越权或敏感信息泄露同时通知安全负责人和仓库所有者。恢复后至少观察 30 分钟。

## 告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [alarm.rules.yaml](../../../../deploy/observability/prometheus/rules/alarm.rules.yaml)。预算按 [Sloth 规格](../../../../deploy/observability/slo/alarm.yaml) 分别结算。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotAlarmOutboxStalled](iot-alarm-outbox-stalled.md) | critical | 平台值班 | 告警事务消息超过一分钟未发布 |
| [IotAlarmPartitionMissing](iot-alarm-partition-missing.md) | warning | 平台值班 | 告警库的完整未来月分区不足 |
| [IotAlarmDeadLetter](iot-alarm-dead-letter.md) | critical | 平台值班 | 告警出现隔离事务消息或新死信 |
| [IotAlarmSignalGap](iot-alarm-signal-gap.md) | critical | 平台值班 | 告警信号出现持续缺号 |
| [IotAlarmReleaseStalled](iot-alarm-release-stalled.md) | warning | 平台值班 | 告警托管发布长时间处于准备态 |
| [IotAlarmDispatchStalled](iot-alarm-dispatch-stalled.md) | critical | 平台值班 | 告警计时或封桶没有按时推进 |
| [IotAlarmTimerReview](iot-alarm-timer-review.md) | critical | 平台值班 | 告警计时意图进入人工复核 |
| [IotAlarmDeliveryUnconfirmed](iot-alarm-delivery-unconfirmed.md) | warning | 平台值班 | 告警通知长时间缺少可核实结论 |
| [IotAlarmNoOnCall](iot-alarm-no-on-call.md) | warning | 平台值班 | 告警路由未找到当班人员 |
| [IotAlarmIntegrityViolation](iot-alarm-integrity-violation.md) | critical | 平台值班 | 告警序号、修订或证据校验异常 |
| [IotAlarmInternalCallsDenied](iot-alarm-internal-calls-denied.md) | warning | 安全值班 | 告警内部接口拒绝了调用 |
| [IotAlarmInternalCallsBurst](iot-alarm-internal-calls-burst.md) | warning | 平台值班 | 告警内部接口调用超过起始预算 |
| [IotAlarmAvailabilityBudgetBurn](iot-alarm-availability-budget-burn.md) | critical / warning | 平台值班 | 告警公开接口可用性的错误预算消耗过快 |
| [IotAlarmSignalLatencyBudgetBurn](iot-alarm-signal-latency-budget-burn.md) | critical / warning | 平台值班 | 合格告警信号在 1 秒内持久响应的错误预算消耗过快 |
