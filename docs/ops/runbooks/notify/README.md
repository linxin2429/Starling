# 通知值班入口

在 [IoT 平台 / 通知与站内信 notify](http://127.0.0.1:3000/d/iot-notify)（UID `iot-notify`）选择告警所属集群。先看控制面接管和出站许可，再看物理尝试、报告与可验证回证。未知项单列，不通过重复发送探测。 在 [P3 总览](http://127.0.0.1:3000/d/iot-p3) 比较上游、下游和最近发布。

本地默认角色为 notify-api 与 notify-egress。检查管理端口，变更端口时以当前发布清单为准。

```bash
for port in 19133 19134; do
  curl --fail --silent --show-error "http://127.0.0.1:$port/readyz"
done
```

```logql
{service_name=~"notify(-api|-egress)?"} | level=~"WARN|ERROR"
```

## 处置边界

由值班人申请，通知负责人和独立审批人核准 DisableNotificationRoute 或 DisableChannel。紧急时在出口撤权，保留接管、报告和查询。恢复须核对批准修订、原许可与未知项，再分渠道开放。

critical 在 5 分钟内确认，目标 30 分钟内缓解。warning 在 30 分钟内确认，目标 4 小时内缓解。跨服务丢失风险立即升级，疑似越权或敏感信息泄露同时通知安全负责人和仓库所有者。恢复后至少观察 30 分钟。

## 告警

发布、隔离、审批和恢复顺序见 [P3 升级与恢复](../../p3-upgrade.md)。规则源文件见 [notify.rules.yaml](../../../../deploy/observability/prometheus/rules/notify.rules.yaml)。预算按 [Sloth 规格](../../../../deploy/observability/slo/notify.yaml) 分别结算。

| 告警 | 级别 | 路由 | 现象 |
|---|---|---|---|
| [IotNotifyOutboxStalled](iot-notify-outbox-stalled.md) | critical | 平台值班 | 通知事务消息超过一分钟未发布 |
| [IotNotifyPartitionMissing](iot-notify-partition-missing.md) | warning | 平台值班 | 通知库的完整未来月分区不足 |
| [IotNotifyReadyBacklog](iot-notify-ready-backlog.md) | warning | 平台值班 | 可调度通知持续积压 |
| [IotNotifyReceiptUnknown](iot-notify-receipt-unknown.md) | warning | 平台值班 | 通知存在持续未决的写出结果 |
| [IotNotifyIntegrityFailure](iot-notify-integrity-failure.md) | critical | 安全值班 | 通知意图或投递证据不一致 |
| [IotNotifyInternalAccessDenied](iot-notify-internal-access-denied.md) | critical | 安全值班 | 通知内部许可或报告接口出现越权调用 |
| [IotNotifyInternalCallSurge](iot-notify-internal-call-surge.md) | warning | 平台值班 | 通知内部调用偏离近期基线 |
| [IotNotifyRequestLossRisk](iot-notify-request-loss-risk.md) | critical | 平台值班 | 通知请求交接存在丢失风险 |
| [IotNotifyAvailabilityBudgetBurn](iot-notify-availability-budget-burn.md) | critical / warning | 平台值班 | 通知公开接口可用性的错误预算消耗过快 |
| [IotNotifyInboxBudgetBurn](iot-notify-inbox-budget-burn.md) | critical / warning | 平台值班 | 合法单目标站内信在 2 秒内入箱的错误预算消耗过快 |
| [IotNotifyDispatchBudgetBurn](iot-notify-dispatch-budget-burn.md) | critical / warning | 平台值班 | 到计划时刻的合法通知在 5 秒内首次写出的错误预算消耗过快 |
