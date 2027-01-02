# Runbook · IotRuleSourceGap

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotRuleSourceGap` |
| 所属服务 | `rule-eval` |
| 严重级别 | critical（整个分区）/ warning（单台设备或内部消息） |
| 负责人 | 规则与交付服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 规则、转发与订阅 rule](http://127.0.0.1:3000/d/iot-rule)，UID `iot-rule`，面板「10 分钟新增来源缺口」「10 分钟因缺口重新计时的窗口」 |
| 关联 SLO | 无 |
| 最后验证 | 2027-01-01，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotRuleSourceGap
  expr: |
    sum by (scope,reason) (
      (iot_rule_source_gaps_total{scope="partition",reason!="SOURCE_RETIRED"} > 0
        and on (job, instance) (
          time() - process_start_time_seconds >= 0 and time() - process_start_time_seconds < 600
        ))
      or increase(iot_rule_source_gaps_total{scope="partition",reason!="SOURCE_RETIRED"}[10m])
    ) > 0
  labels:
    severity: critical
    service: rule
  annotations:
    summary: "规则服务漏掉上报，整个分区的窗口重新计时"
    description: "近 10 分钟登记约 {{ $value | humanize }} 个认不出设备的缺口，原因为 {{ $labels.reason }}。先制止继续丢失。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-source-gap.md"
- alert: IotRuleSourceGap
  expr: |
    sum by (scope,reason) (
      (iot_rule_source_gaps_total{scope!="partition"} > 0
        and on (job, instance) (
          time() - process_start_time_seconds >= 0 and time() - process_start_time_seconds < 600
        ))
      or increase(iot_rule_source_gaps_total{scope!="partition"}[10m])
    ) > 0
  labels:
    severity: warning
    service: rule
  annotations:
    summary: "规则服务漏掉个别设备的上报或内部消息"
    description: "近 10 分钟登记约 {{ $value | humanize }} 个缺口，范围为 {{ $labels.scope }}，原因为 {{ $labels.reason }}。"
    runbook_url: "docs/ops/runbooks/rule/iot-rule-source-gap.md"
```

## 2. 含义

有消息没有参与规则判断，也不会再处理。规则服务已经登记缺口并继续处理后面的消息，受影响的窗口从缺口之后重新计时，不需要停用再启用规则。处理的重点是找出原因，避免继续丢失。

`scope` 表示影响范围：

| 取值 | 影响 |
|---|---|
| `device` | 只有丢数据的设备重新计时 |
| `partition` | 认不出设备，该分区全部租户的设备窗口重新计时 |
| `stream` | `DOMAIN` 或 `TIMERS` 中的内部消息。设备窗口不受影响，由告警回流和定时器对账补齐 |

`reason` 表示原因：

| 取值 | 原因 |
|---|---|
| `DEAD_LETTER` | 消息内容有误或重试用尽，已转入死信 |
| `ISOLATED` | processor 隔离了上报，常见原因是产品长时间无法回源 |
| `FRAME_CORRUPT` | 遥测日志中的帧无法解码 |
| `FRAME_LOST` | 遥测日志中的帧在处理之前被删除，见 [IotTelemetryFrameLost](../telemetry/iot-telemetry-frame-lost.md) |
| `RETENTION`、`FILTERED_RETENTION` | 消息在处理之前超过保留期或被清理。原因与 `MISSING_PROOF` 相同、但消息已从流中删除时也记为 `RETENTION` |
| `MISSING_PROOF` | 消息已确认，但没有处置记录。常见原因是最后一次处理中途退出，之后只补写了死信 |
| `BROKER_LOSS` | NATS 报告存储中缺少消息 |
| `STREAM_REPLACED`、`UNLOCATED_LOSS` | 流被重建，或 NATS 说不出丢失范围。来源随即封存，按 [IotRuleSourceSealed](iot-rule-source-sealed.md) 处理 |

按计划更换来源代时登记的 `SOURCE_RETIRED` 不触发告警。恢复封存的来源时登记的 `STREAM_RECOVERED` 没有指标，只出现在第 5 节第 3 步的查询中。

## 3. 影响

- 跨越缺口的窗口会推迟结论。从登记缺口的时刻算起，缺报最多推迟一个宽度加 2 秒，设备一直沉默时仍会告警。其余规则还要等到采样时刻晚于登记时刻 2 秒的上报，设备时钟偏慢时相应更晚。登记之前的重试、积压和死信等待另计。
- 已触发的告警保持原状态，不会因缺口误报或误恢复。
- 连续计数从 0 重新累计，同一次持续异常可能再触发一次。
- 丢失的离线或上线事件不能补出，设备下一次上线或离线后恢复正常。
- 持续丢失时窗口会反复重新计时，宽度大于丢失间隔的规则始终得不出结论。

## 4. 严重级别与响应时限

整个分区的缺口为 critical，5 分钟内确认，目标 30 分钟内缓解。其余为 warning，30 分钟内确认，目标 4 小时内缓解。

## 5. 排查步骤

1. 在看板确认范围、原因和开始时间，判断是一次性的还是仍在增长，与发布、NATS 维护和流清理的时间比较。

   ```promql
   sum by (scope,reason) (increase(iot_rule_source_gaps_total[10m]))
   sum by (operator) (increase(iot_rule_source_resumes_total[10m]))
   ```

2. 在 Loki 限定相同时间窗，按原因查找线索。日志都不含上报正文。

   ```logql
   {service_name="rule-eval"} | json | level="ERROR"
   ```

   | 原因 | 日志与字段 |
   |---|---|
   | `DEAD_LETTER`，来自 EVENTS、`DOMAIN` 或 `TIMERS` | 「消息已转入 DLQ」，字段 `consumer`、`mid`、`tenant_id`、`type`、`reason`。不含流名和序号，用 `mid` 在死信中查 |
   | `DEAD_LETTER`，来自遥测日志 | 「规则记录重试用尽，已转入死信」，字段 `partition`、`frame`、`index`。持续失败的设备只在第一次用尽时记录，内容非法的记录没有日志，都以死信 `dlq.rule.rule-eval` 为准 |
   | `FRAME_LOST` | 「标准化日志缺少尚未处理的帧，登记缺口」，字段 `partition`、`from`、`to` |
   | `ISOLATED` | 规则服务没有日志。上报在死信 `dlq.processor.processor-telemetry`，带有产品与设备 |
   | 其余原因 | 规则服务没有日志，用下一步的查询 |

3. 查询登记的缺口。用只读账号 `rule_ro` 连接 `iot_rule`。来源进度属于平台保留租户，查询前必须先设置租户，否则报 `unrecognized configuration parameter "app.tenant_id"`。

   ```sql
   BEGIN READ ONLY;
   SELECT set_config('app.tenant_id', '00000000-0000-7000-8000-000000000001', true);
   SELECT stream_name, durable, completed, gap_reason, gap_end,
          coalesce(partition_gap_end >= gap_end, false) AS whole_partition
   FROM rule_source_progress WHERE gap_end IS NOT NULL ORDER BY gap_end DESC;
   ROLLBACK;
   ```

   `gap_reason` 和 `gap_end` 是最近一次缺口的原因与界限。`whole_partition` 为真，表示这次影响整个分区，滚动升级期间上一版本仍在运行时也为真。不要用 `partition_gap_end` 是否有值来判断，它保留以前的界限，不会清空。`gap_first` 和 `gap_last` 是历次缺口的最小和最大序号，不是这一次的范围。

4. 影响单台设备时，用同一账号查询该租户丢过上报的设备。租户取自第 2 步的日志或死信，在 psql 中以 `-v tenant_id=<租户 ID>` 传入。

   ```sql
   BEGIN READ ONLY;
   SELECT set_config('app.tenant_id', :'tenant_id', true);
   SELECT device_id, gap_end, reason FROM rule_device_gap
   WHERE tenant_id = :'tenant_id'::uuid ORDER BY gap_end DESC LIMIT 50;
   ROLLBACK;
   ```

## 6. 处置

- `DEAD_LETTER`：按[死信手册](iot-rule-dead-letter.md)查看原消息。内容有误时修正上报方或规则，重放只处理消息本身，不撤销已登记的缺口。
- `ISOLATED`：恢复产品服务或修正产品配置，见 [processor 手册](../processor/README.md)。
- `RETENTION`、`FILTERED_RETENTION`、`FRAME_LOST`：查出谁清理了流或缩短了保留期，并检查消费者为什么落后。先恢复消费，再恢复原保留设置。查不到清理操作时，按下一条排查 `RETENTION`。
- `MISSING_PROOF`：消息得到确认，但规则服务没有登记它的处置结果。先看日志「消息已转入 DLQ」，`reason` 为 `max_deliver` 且 `delivered` 大于 5 的，是最后一次处理中途退出，之后补写了死信。查明 `rule-eval` 在那之前为什么退出（OOM、强制终止、节点故障），再按 `DEAD_LETTER` 处理原消息。没有这条日志时，检查是否有人用 `nats` 命令或其他程序确认了 `rule-eval` 的消息，或改动过它的消费者。
- `FRAME_CORRUPT`：遥测日志中的一帧无法解压或解码，帧内全部设备的上报都没有参与判断。先核对 processor 与规则服务的版本是否兼容，不兼容时升级规则服务。版本没有问题时，由 NATS 值班核对存储和副本状态。
  - 帧序号在第 3 步的查询中加上 `gap_last` 取得，遥测日志按次序处理，它就是这一帧。登记时刻是 `gap_end` 减 2 秒。
  - 全部读者越过之后，维护任务每 2 秒自动裁剪一次，只保留末帧，所以这一帧多半已经不在。先用 `nats stream get TELEMETRY_<分区> <帧序号>` 试取，取到就保存下来，交给规则服务负责人。
  - 已经不在时，查看 data-writer 为同一帧登记的覆盖缺口，核对时序数据少了哪一段，再对照同一时刻 processor 与 NATS 的日志、版本发布和节点故障记录。
- `BROKER_LOSS`：由 NATS 值班核对存储和副本状态。
- 缺口仍在增长且暂时无法修复时，通知受影响的租户：持续、缺报和计数类规则可能得不出结论。

禁止修改 `rule_source_progress` 或 `rule_device_gap`，也不要删除并重建消费者。清除登记会把丢失的上报当成没有上报，造成误报。

## 7. 升级路径

仍在增长的分区缺口、`BROKER_LOSS` 和 `MISSING_PROOF` 立即联络规则服务负责人和 NATS 值班。30 分钟内不能制止时升级至架构负责人。

## 8. 事后

10 分钟内没有新缺口后告警自动解除。抽查一条受影响的规则，确认它在一个窗口宽度内重新给出结论。记录范围、原因、持续时间和受影响的租户数量。

## 9. 相关链接

[服务值班入口](README.md) · [缺口与恢复](../../../design/rule.md#105-来源缺口与恢复) · [重新计时的规则](../../../design/rule-runtime.md#75-来源缺口后的重新计时) · [实际规则](../../../../deploy/observability/prometheus/rules/rule.rules.yaml)
