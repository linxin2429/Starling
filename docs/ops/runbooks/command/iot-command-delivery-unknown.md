# Runbook：IotCommandDeliveryUnknown

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotCommandDeliveryUnknown` |
| 所属服务 | `command` |
| 严重级别 | warning |
| 负责人 | 数据面 command |
| 值班组 | 数据面 command |
| 看板 | 指令下发 command（`iot-command`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotCommandDeliveryUnknown
  expr: |
    sum(increase(iot_command_failures_total{reason="COMMAND_DELIVERY_UNKNOWN"}[10m])) > 100
  labels:
    severity: warning
    service: command
  annotations:
    summary: "下发结果未知的指令十分钟内超过 100 条"
    description: "当前约 {{ $value | humanize }} 条无法确认写出结果。"
    runbook_url: "docs/ops/runbooks/command/iot-command-delivery-unknown.md"
```

## 2. 含义

十分钟内超过 100 条指令因无法确认是否写出而失败。command 没有收到接入节点的有效回执，此后十分钟也没有收到送达回执或设备应答，无法判断设备是否收到。

- **服务调用**在首次结果未知后就不再重发，至多写入设备连接一次。
- **属性设置和自定义下行**在这十分钟内仍以同一内容重发，到期后停止。

失败比故障发生晚约十分钟。补发时 command 退出或 PostgreSQL 中断、设备随后离线的，最多再晚一个核对周期（约 11 分钟）。确定没有写出的指令不计入。

有效期不超过十分钟的指令先到有效期，以 `STATE_EXPIRED` 结束，不计入本告警，但同样可能已经执行，特征是 `delivery_unconfirmed` 为 true。指标没有单独统计它们，用 `iot_command_dispatch_total{result="unknown"}` 观察结果未知的下发次数，其中不含 command 在记录结果前退出的。

## 3. 影响

设备可能已执行，也可能没有收到。平台不再下发这些指令，需由调用方核实后决定是否重新调用。没有核实就重新调用，会使不可重复的操作执行两次。

## 4. 严重级别与响应时限

- warning 级须在 30 分钟内确认，4 小时内缓解。值班群跟踪。

## 5. 排查步骤

在 `iot-command` 选择告警前 40 分钟至当前，在同一数据源的 Explore 比较以下序列。先用第二条找出 `result="unknown"` 开始上升的时刻，它就是故障时刻。

```promql
sum by (reason) (increase(iot_command_failures_total[10m]))
```

```promql
sum by (trigger, result) (rate(iot_command_dispatch_total[5m]))
```

```promql
sum by (result) (increase(iot_connector_downlink_results_total[10m]))
```

核对故障时刻前后的以下情形。

1. **接入节点突然退出或停顿。** 查看 connector 的重启、OOM 和节点租约。
2. **NATS 网络中断。** 查看 command 与 connector 的 NATS 断开和重连日志。command 已知断开时不会发送，只有尚未发现断开时发出的请求才会结果未知。
3. **command 在记录结果前退出。** 查看 command 的重启记录。这类指令不计入第二条的 `unknown`，只在十分钟后计入失败数。

按 mid 关联 command.dispatch、connector 写出和 delivery 事件。connector 已写出而 command 为 `unknown`，说明只是回执没有送回。`TIMEOUT` 是设备没有按时应答，不计入本告警。

## 6. 处置

先恢复节点通信以及 `command-delivery`、`command-reply` 的消费。积压的回执和应答处理后，失败的指令会补记证据，状态不变。

再逐条核实受影响的指令，禁止批量重发。

1. 在受影响的租户内调用 `ListCommands`，按 `create_time` 分别过滤 `state=STATE_FAILED` 和 `state=STATE_EXPIRED`。前者只看 `error_reason` 为 `COMMAND_DELIVERY_UNKNOWN` 的，后者只看 `delivery_unconfirmed` 为 true，或 `sent_time` 为空而已补记应答或送达的。离线排队后才补发的指令创建得更早，按故障前的排队情况放宽起点。
2. `reply_code` 不为 0，说明设备已经处理并返回结果，以应答码和 `output` 为准。
3. `delivered_time` 不为空，说明设备已经收到，按可能已执行处理。
4. 两者都没有时，查询设备的实际状态，例如读取相关属性、业务序号或执行记录。确认没有执行，或重复执行不影响结果，才重新调用。无法确认时交由现场核实。

重新调用会创建新指令，`id` 也不同，设备不会当作重复。需要经常安全重试的服务，由产品把业务操作号定义为服务的输入参数，做法见[设备 SDK](../../../design/device-sdk.md) 第 6.4 节。

恢复后核查新指令结果可确认，历史未知记录已有可追踪的处理结论。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

确认影响扩大或预计无法按时缓解时，通知服务负责人和相应依赖的值班人员，交接包含时间线、受影响实例及已执行操作。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/command.rules.yaml) · [服务设计](../../../design/command.md) · [可观测性规范](../../../standards/observability.md)
