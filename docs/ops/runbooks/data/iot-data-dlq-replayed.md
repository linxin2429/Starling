# Runbook：IotDataDlqReplayed

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotDataDlqReplayed` |
| 所属服务 | `data` |
| 严重级别 | info |
| 负责人 | 数据面 data |
| 值班组 | 安全值班与 数据面 data |
| 看板 | 时序数据 data（`iot-data`） |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 规则测试 |

## 1. 告警定义

```yaml
- alert: IotDataDlqReplayed
  expr: |
    sum(increase(iot_data_dlq_operations_total{operation="replay",result="succeeded"}[10m])) > 0
  labels:
    severity: info
    service: data
    team: security
  annotations:
    summary: "data 执行了死信重放"
    description: "10 分钟内成功重放 {{ $value | humanize }} 条，包含批量任务。"
    runbook_url: "docs/ops/runbooks/data/iot-data-dlq-replayed.md"
```

## 2. 含义

data 执行了死信重放。

## 3. 影响

重放会重新进入原消费链路并可能触发业务副作用，需有可验证授权。

## 4. 严重级别与响应时限

- 安全值班确认来源并在下一个工作日前记录结论，可疑调用立即按安全事件升级。

## 5. 排查步骤

在 `iot-data` 选择告警前后各 30 分钟，在同一数据源的 Explore 比较以下序列。

```promql
sum by (operation, result) (increase(iot_data_dlq_operations_total[10m]))
```

```promql
sum by (consumer) (increase(iot_data_dlq_replay_published_total[25h]))
```

```promql
consumer:iot_mq_replayed_messages:increase15m
```

比对变更工单、调用主体、重放任务和逐次审计，检查范围、原始 subject 与允许的消费者。批量任务按消息计数。

### 5.1 核实 P3 来源

1. 使用平台租户内具备对应权限的用户身份访问 `GET /api/v1/dlqConsumers` 和 `GET /api/v1/dlqMessages`。禁止代租户调用。消费者的 `replayable` 只说明该来源有获准的种类，单条还需检查消息上的 `replayable`。详情读取会写审计。
2. 在工单记录 DLQ 序号、实际消费者、原流和序号、原 mid、租户、失败原因及重放次数。P3 消息只展示标识和计数。不要把原始正文、模板、变量、收件人、密文或设备报文拷贝到日志、工单或聊天中。
3. 对照[处置矩阵](../../../design/p3-contracts.md#92-data-api-的处置矩阵)查原路由及所有受影响消费者。重放会投向全部匹配的 durable，例如属性可能同时到达写入、最新值和规则求值。往一条受影响的链路补投前，要核对其他链路已有的记录和幂等键。

| 真实来源 | 允许的操作与核对项 |
|---|---|
| `rule-eval` | 仅 PROPERTY、EVENT、STATUS、REPLY、DELIVERY、RAW、COMMAND。确认来源、租户、设备、产品和分区，沿用原始 `simulated`、`backfill`、接收时刻及逐点资格。缺失的首次资格不可补填 |
| `data-writer-tdengine` | 仅原有 PROPERTY、EVENT、STATUS。扩大消费范围是为登记进度，不能从此入口重放 RAW、REPLY、DELIVERY 或 COMMAND。仅此旧入口允许原事件路由中已确认截断的 EVENT 原文重送，仍无法解码时会再次隔离 |
| `processor-uplink`、`processor-script-{pool}` | 依据[上行来源和关闭边界](../../../design/p3-ingest.md#33-使用前验证清理边界)核对切换代和首次 UPLINK 分区、序号。反复重放仍保留首次的 `Iot-Source-Epoch`、`Iot-Source-Partition` 和 `Iot-Source-Sequence`。脚本池还要核对目标池、`Iot-Plan-Phase` 和 `Iot-Plan-Digest`。processor 会复核计划与退役位置，禁止提取计划正文、伪造凭据或用新参数重算 |
| `rule-timer`、`alarm-timer`、`data-timer` | rule 限 wait、delay、cron。alarm 限 escalation、storm。data 仅限 cron。要由所属服务再核实原意图、代次、发生历史和授权。所有 `orphan_check` 交所属服务做漏日核对 |
| 新增业务 DOMAIN、导出等任务、SINK、SUB、NOTIFY、RULE_EXEC 和 INGEST_RECEIPTS | 禁止直接重投。通知各自服务负责人按持久事实补偿。任务失败后重新核权，归档按原 record_id 对账，未证的处理位置保留缺口 |

### 5.2 原始上行与退役保护

data-api 在受理和发送前以主库重新核实首次 UPLINK 的来源代、分区、流序号、切换基线和退役意图。另以受限的 `PROC_PLAN_<p>` INFO 权限核实原计划头。没有原计划、原位置已退役、来源代不符或退役处理中时停止重放，禁止扩大账号权限读取计划正文。

平台租户的 `data_dlq_replay_fence` 保护已重放但尚未核清的新物理位置。已确认重复的 PubAck，或已确定失败且证明目标未写入时，按单笔清除对应保护。结果不明时保留原 U 的清理保护，不按时间自动到期，按原条件复投或交审计查证。收到新写入的明确回执后，只有 writer 已证明 UPLINK 或 SCRIPT_RETRY 的连续处理前缀覆盖受保护的新位置，才允许回收原 U。不得删除保护、提前抬高水位或改造源坐标以绕过核对。

## 6. 处置

1. 确认根因已修复、授权仍有效后，通过 `POST /api/v1/dlqMessages/{序号}:replay` 或 `POST /api/v1/dlqReplayTasks` 执行已批准的恢复。未授权时按权限取消任务并隔离操作身份，追查已经发布的消息和下游影响。
2. 原文、原 subject 和 `ce-id` 必须保留。按递增的 `Iot-Replay` 和 `Nats-Msg-Id=<mid>-r<n>` 查目标消费与幂等结果。只有目标流 PubAck 明确后才能清除死信。确认超时可能已经送达，先按原键和失败审计复核，禁止手工另造消息。
3. 遇到 `DLQ_MESSAGE_NOT_REPLAYABLE`，交由原服务处理。遇到 `UNAVAILABLE`，核实激活代是否冻结、主库是否可读以及 NATS 与审计是否可用，恢复后再核对。确有丢弃依据且经授权时，使用 `:discard` 并提交不含敏感信息的理由。禁止通过 NATS 客户端手工删除或重发。

恢复后核对实际消费及审计数量，未解释的差异进入安全调查。若与发布直接相关，按[值班入口](README.md)退回最近兼容版本，保留审计和持久化状态。

## 7. 升级路径

同时通知安全值班。发现非预期调用、权限或数据变化时，隔离来源，保留访问受控的审计证据，立即按安全事件升级。

## 8. 事后

工单记录首次异常和恢复时间、直接原因、处置动作及验证数据。对误报或漏报补充同类规则测试，演练后更新验证日期。

## 9. 相关链接

[值班入口](README.md) · [规则](../../../../deploy/observability/prometheus/rules/data.rules.yaml) · [服务设计](../../../design/data.md) · [可观测性规范](../../../standards/observability.md)
