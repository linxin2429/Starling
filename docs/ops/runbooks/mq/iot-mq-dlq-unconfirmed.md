# Runbook · IotMqDlqUnconfirmed

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，平台基础设施组与原消费者负责人 |
| 严重级别 | critical |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-29，隔离 JetStream 故障注入和 promtool 触发、合并及恢复测试 |

## 1. 告警定义

```yaml
- alert: IotMqDlqUnconfirmed
  expr: |
    sum by (svc) (
      (iot_mq_dlq_unconfirmed_total > 0
        and on (job, instance) (
          time() - process_start_time_seconds >= 0 and time() - process_start_time_seconds < 300
        ))
      or increase(iot_mq_dlq_unconfirmed_total[5m])
    ) > 0
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "JetStream 投递耗尽且死信转存未获确认"
    description: "{{ $labels.svc }} 近 5 分钟约 {{ $value | humanize }} 次末次转存或补转未确认，请从日志取得原流、消费者和序号，核对业务接管与死信"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-dlq-unconfirmed.md"
```

## 2. 含义

至少一次末次写入（`delivery`）、通告取原件（`advisory_read`）或通告补写（`advisory_publish`）未确认。第一次失败即需排查，因为最后一次 Nak 后可能不再投递。一次源消息可贡献多次失败。补转也可能已经成功，或原写只丢了 PubAck。

## 3. 影响

业务接管、死信、两者皆无或两者同时存在都可能。新进程启动后 5 分钟内用正计数覆盖首次抓取前的失败，其余时间看增量。进程在抓取前退出、前 5 分钟漏抓、启动时间异常或 Core 通告漏收均可能漏报。即使没有告警或积压归零，要求完整性的链路仍须核对实际前缀。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，目标 30 分钟内缓解。涉及不可逆操作时先冻结相关新增派发，避免重复执行。

## 5. 排查步骤

1. 按[共同检查](README.md#共同检查)验证抓取、总线仲裁、磁盘及 ACL。告警按消费服务 `svc` 聚合。把下列查询中的 `data` 替换成告警的 `svc`，查看告警时刻前后至少 5 分钟的计数曲线和日志，找出相关副本、阶段和每条原消息。若采集或进程中断，从最后可信检查点查到冻结后的实测流尾。

   ```promql
   iot_mq_dlq_unconfirmed_total{svc="data"}
   ```

   ```logql
   {service_name=~".+"} |= "未确认转入 DLQ" | svc="data" | line_format "{{.stream}} {{.consumer}} {{.seq}} {{.delivered}} {{.stage}}"
   ```

2. 使用受控只读上下文，`STREAM` 和 `CONSUMER` 分别取日志中的物理流名 `stream` 和 durable 名 `consumer`。核对创建时间、过滤范围和 MaxDeliver。按来源代、原流、原序号、消费者合并工单。不要把命令原始输出贴入工单。

   ```bash
   nats stream info "$STREAM"
   nats consumer info "$STREAM" "$CONSUMER"
   nats stream info DLQ
   ```

3. 通过受控查询按 MQ-58 的原流、原序号和消费者核对死信及重放审计。另查服务的事务 inbox、条件更新后的业务版本或下游持久回执。仅匹配某个 MID、JetStream AckFloor 已越过、`NumPending=0` 或查不到死信都不足以结案。涉及接入证据时按下节逐段核对。

### 按源序号核对接入证据

只适用于 processor 的 UPLINK、SCRIPT_RETRY 和 data-writer-tdengine 的 EVENTS。使用已有权限的只读会话查询 `iot_data` 平台表，先从可信基线核对物理流创建时刻、消费者拓扑和来源代。把 psql 变量 `epoch`、`stream` 设为原代与原流，`lo`、`hi` 为正的原序号闭区间，每页至多 8192 个位置。不得按 DLQ 自身的序号查询。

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

## 6. 处置

- 保全原流、durable、现有死信、来源代、业务记录和备份。入流快于取证或剩余保留期不足时，按[恢复手册](../../p3-upgrade.md)限制受影响入口。修复 DLQ 的容量、授权、消息大小或连接故障，复核原件是否仍可读取。禁止伪造通告、直接发布原文、手工确认或填位。
- 已有业务接管时核对终态和未决副作用，禁止再次执行。只有死信时走[受审计处置](iot-mq-dlq-messages.md#6-处置)。接入证据还须核对原位、重放见证及新位置，按[原位补证](../../../design/p3-ingest-recovery.md#31-逐个原始位置补证)处理。
- 原件仍在但无死信时，保存受控证据索引，联系业务负责人核实可信备份和原处理决定。缺少原死信时不能直接使用上述原位补证。无可核实的补救路径则登记损失，严格来源按[旧代封存与新边界](../../../design/p3-ingest-recovery.md#4-无法核实的旧代与新边界)双人审批。其余链路按各自故障手册隔离未决效果。

## 7. 升级路径

立即通知原消费者负责人，15 分钟未缓解升级消息总线负责人，30 分钟未缓解升级架构组。审计、吊销和租户边界问题同步安全值班。

## 8. 事后

逐个源位置登记处理结论、审计索引和未解决范围，确认已恢复的链路能连续接管受控样本，观察 30 分钟。告警自然消退仅表示观察窗内未见新失败。回退旧副本后监控会失去该指标，继续核对来源和业务记录。

## 9. 相关链接

[MQ-50、MQ-58](../../../standards/messaging-nats.md) · [转存反例](../../../design/tla/messaging/README.md#m2-最后一投和通告补转都失败) · [位图折叠](../../../../services/data/internal/biz/coverage/progress.go) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
