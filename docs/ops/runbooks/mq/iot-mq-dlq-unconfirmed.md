# Runbook · IotMqDlqUnconfirmed

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，平台基础设施组与原消费者负责人 |
| 严重级别 | warning |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2027-01-01，隔离 JetStream 故障注入和 promtool 触发、合并及恢复测试 |

## 1. 告警定义

```yaml
- alert: IotMqDlqUnconfirmed
  expr: sum by (svc) (increase(iot_mq_dlq_unconfirmed_total[10m])) > 0
  for: 15m
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "死信持续写入失败"
    description: "{{ $labels.svc }} 近 10 分钟约 {{ $value | humanize }} 次死信写入未确认，已持续 15 分钟。原消息仍在重试，须在超过流的保留期之前恢复 DLQ 写入"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-dlq-unconfirmed.md"
```

## 2. 含义

消费者要把消息转入 DLQ，但连续 15 分钟没有取得写入确认。原消息没有丢失，它留在原来的流中，按最长 5 分钟的间隔重试。处理次数已用完的消息不再执行业务处理，只重试写入死信。未确认也可能是已经写入而回执丢失，DLQ 中可能因此出现同一原序号的两条记录。

偶发失败会自动恢复，不触发告警。

## 3. 影响

- 每条等待转存的消息占用一个 `MaxAckPending` 名额。名额占满后，该消费者停止接收新消息，随后出现[积压](iot-mq-consumer-backlog-growing.md)或[无确认](iot-mq-consumer-no-ack.md)告警。
- 原消费者在该流上的连续确认位置停在这条消息之前，其他消息照常处理。依赖这个位置的功能会等待：`data-writer-tdengine` 受影响时，该分区设备的最新值回填超时。`rule-eval` 受影响且消息没有留下处置记录时，该分区的窗口规则不再前进，死信写入后从缺口之后重新计时，并触发 [IotRuleSourceGap](../rule/iot-rule-source-gap.md)。
- 每次写入若因无应答而超时，会占用一个处理协程约 10 秒，该消费者处理健康消息的速度随之下降。
- 原消息超过流的保留期后被删除，此时既没有处理结果，也没有死信。各流的保留期见[容量设计](../../../design/jetstream.md)。
- 依赖死信回调的处置会推迟到写入成功之后，例如 apigw 在吊销事件进入死信时要求重新核对令牌。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，目标 4 小时内缓解。同时出现消费者无确认告警，或涉及审计、吊销和租户边界时，按 critical 响应。

## 5. 排查步骤

1. 按[共同检查](README.md#共同检查)确认 NATS 存活、各流有 leader、磁盘有空间。把查询中的 `data` 替换成告警的 `svc`，取得涉及的流、消费者、原序号和错误原因。

   ```promql
   iot_mq_dlq_unconfirmed_total{svc="data"}
   ```

   ```logql
   {service_name=~".+"} |= "未确认转入 DLQ" | svc="data" | line_format "{{.stream}} {{.consumer}} {{.seq}} {{.delivered}} {{.reason}} {{.cause}} {{.error}}"
   ```

2. 使用受控只读上下文核对 DLQ 与原消费者，`STREAM` 和 `CONSUMER` 取日志中的 `stream` 和 `consumer`。不要把命令的原始输出贴入工单。

   ```bash
   nats stream info DLQ
   nats stream info "$STREAM"
   nats consumer info "$STREAM" "$CONSUMER"
   ```

   消费者不应有投递次数上限。若 `Maximum Deliveries` 显示具体数字，说明旧版本副本把上限写了回来，这时服务端会在次数用完后放弃消息，按第 6 节处理。

   `cause` 是业务处理失败的原因。次数用完后的重试只显示“处理次数已用完”，原始原因在同一 `seq` 更早的日志中。

3. 按错误原因定位。

   | 现象 | 原因与处理 |
   |---|---|
   | 全部服务同时出现 | DLQ 没有 leader、磁盘写满或 NATS 集群失去仲裁。先恢复集群 |
   | 只有一个服务，日志有 `Permissions Violation` | 该账号缺少 `dlq.<svc>.<consumer>` 的发布权。补上授权 |
   | 只有个别消息，错误为超过大小上限 | 原消息加上死信头之后超过 NATS 的 `max_payload`（1 MB）。临时调大该值并重载 NATS，再重启该服务的一个副本。已建立的连接沿用旧值，重新连接后才生效。写入后恢复原值 |

4. 比较原序号与流的首序号，以及消息时间与保留期，估算剩余时间。

## 6. 处置

1. 恢复 DLQ 的写入能力。修复后消费者在 5 分钟内自动补做死信，不需要手工搬运消息。除调整 `max_payload` 外也不需要重启服务。
2. 剩余保留期不足以完成修复时，先按[恢复手册](../../p3-upgrade.md)限制受影响的入口，导出原消息作为受控证据。
3. 服务端上限被写回时，新版副本会在 15 秒内重新取消，日志为“服务端投递上限被改回，已重新取消”。上限反复出现或没有取消时，确认该服务的全部副本已经升级，且账号有更新消费者的权限。预建的 durable 用 `iotctl nats init` 取消，再用 `nats status` 核对。上限生效期间被放弃的消息不会恢复投递，按下节核对。
4. 不要手工确认原消息、删除或重建 durable、清理原流，也不要把原文直接发布到 DLQ。
5. 恢复后 DLQ 中的消息按[死信处置](iot-mq-dlq-messages.md#6-处置)审计、重放或丢弃。同一原序号有两条记录时只处置一次。

### 原消息已经丢失时核对接入证据

原消息已超过保留期或被服务端放弃，且 DLQ 中没有对应记录时，按原流、原序号和消费者核对业务记录、事务 inbox 或下游回执。`NumPending=0` 和 DLQ 为空都不能说明业务已经完成。

processor 的 UPLINK、SCRIPT_RETRY 和 data-writer-tdengine 的 EVENTS 另有处理凭证。使用已有权限的只读会话查询 `iot_data` 平台表，先从可信基线核对物理流创建时刻、消费者拓扑和来源代。把 psql 变量 `epoch`、`stream` 设为原代与原流，`lo`、`hi` 为正的原序号闭区间，每页至多 8192 个位置。不得按 DLQ 自身的序号查询。

```sql
WITH bounds AS (
  SELECT :'lo'::bigint AS lo, :'hi'::bigint AS hi
)
SELECT p.stream_created_at, p.frozen_reason, p.base_seq, p.contiguous_seq,
       p.tail_seq, s.seq,
       CASE WHEN s.seq <= p.base_seq THEN 'baseline'
            WHEN s.seq > p.tail_seq THEN 'unverified_tail'
            WHEN s.seq <= p.contiguous_seq THEN 'folded'
            WHEN get_bit(b.bits, ((s.seq-1)%8192)::int) = 1 THEN 'recorded'
            ELSE 'unproven' END AS evidence
FROM ingest_progress p
CROSS JOIN bounds r
CROSS JOIN LATERAL generate_series(r.lo, CASE WHEN r.lo > 0 AND r.hi >= r.lo
    AND r.hi-r.lo < 8192 THEN r.hi END) AS s(seq)
LEFT JOIN ingest_bitmap b ON b.progress_id=p.id AND b.block_no=(s.seq-1)/8192
WHERE p.source_epoch=:'epoch'::uuid AND p.stream=:'stream'
ORDER BY s.seq;
```

结果行数必须等于 `hi-lo+1`。空结果、身份不符、已冻结或尾部未核实，保持隔离并查原始记录。`baseline` 只代表切换前的边界。`folded` 已进连续前缀，`recorded` 已有未折叠的处理位，二者只说明该段处理凭证。`unproven` 包括在途和缺失，排空后仍未证的逐项核实。所有位置都不能代替下游副作用证明，尤其不能用 writer 的位置证明 rule 已接管。

- 已有业务接管时核对终态和未决副作用，禁止再次执行。接入证据还须核对原位、重放见证及新位置，按[原位补证](../../../design/p3-ingest-recovery.md#31-逐个原始位置补证)处理。
- 没有可核实的补救途径时登记损失，严格来源按[旧代封存与新边界](../../../design/p3-ingest-recovery.md#4-无法核实的旧代与新边界)双人审批。其余链路按各自故障手册处理。

## 7. 升级路径

30 分钟未定位时通知消息总线负责人和原消费者负责人，4 小时未缓解或剩余保留期不足一半时升级架构组。审计、吊销和租户边界问题同步安全值班。

## 8. 事后

确认 `iot_mq_dlq_unconfirmed_total` 不再增长、原消费者的未确认数回落，DLQ 收到了日志中列出的每个原序号。登记丢失的消息和处理结论，观察 30 分钟。

## 9. 相关链接

[MQ-50、MQ-58](../../../standards/messaging-nats.md) · [ADR-0084](../../../adr/0084-client-side-delivery-limit.md) · [转存模型](../../../design/tla/messaging/README.md#m2-死信写入之前服务端不放弃消息) · [位图折叠](../../../../services/data/internal/biz/coverage/progress.go) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
