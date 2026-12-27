# Runbook · IotMqConsumerBacklogGrowing

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，平台基础设施组与受影响服务负责人 |
| 严重级别 | warning |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-25，promtool 触发与恢复测试，未进行生产故障演练 |

## 1. 告警定义

```yaml
- alert: IotMqConsumerBacklogGrowing
  expr: |
    (stream_consumer:iot_mq_backlog_messages:max > 0)
    and (delta(stream_consumer:iot_mq_backlog_messages:max[2m]) > 0)
    unless on (consumer_name) (
      label_replace(max by (consumer) (iot_mq_consumer_paused), "consumer_name", "$1", "consumer", "(.+)") == 1
    )
  for: 10m
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "JetStream 消费积压持续增长"
    description: "{{ $labels.stream_name }} / {{ $labels.consumer_name }} 有 {{ $value }} 条未完成消息，连续 10 分钟的两分钟增量均为正"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-consumer-backlog-growing.md"
```

## 2. 含义

同一流和 durable 的未投递与已投递未确认数量之和，在连续 10 分钟内每次评估的近 2 分钟增量均为正。单次突发后稳定的积压不满足该条件。

## 3. 影响

积压集中在单个 EVENTS 分区时，部分设备的状态更新会滞后。AUDIT 延迟会影响审计查询，TASKS 延迟会推迟文件任务，DOMAIN 延迟会影响缓存和吊销传播。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，目标 4 小时内缓解。出现拒写或数据丢失风险时立即升级。

## 5. 排查步骤

先检查 `max by (consumer) (iot_mq_consumer_paused)`。同一 durable 任一副本因熔断暂停时，这条告警停止计时。按对应服务的熔断告警恢复依赖，恢复拉取后再次观察 10 分钟。

在看板对比同一 durable 的各分区，核对发布、处理耗时、重投和数据库余量。

```promql
topk(10, stream_consumer:iot_mq_backlog_messages:max)
sum by (consumer,result) (rate(iot_mq_messages_handled_total[5m]))
histogram_quantile(0.99, sum by (consumer,le) (rate(iot_mq_handler_duration_seconds_bucket[5m])))
sum by (consumer) (rate(iot_mq_redelivered_messages_total[5m]))
```

```bash
nats consumer info EVENTS_0 device-status
nats consumer report EVENTS_0
```

比较 NumPending、NumAckPending 和 MaxAckPending。若不再确认，优先转到[无确认处置](iot-mq-consumer-no-ack.md)。

## 6. 处置

1. 暂缓批量作业，核对最近是否有入流尖峰、实例缩容、消费错误或数据库慢查询。
2. 如果处理耗时变长，先恢复下游。仅在数据库、连接池和 MaxAckPending 足以支撑时增加消费副本。
3. 单分区偏斜时限制异常来源并检查路由。保留既有分区数，不直接更改分区映射。

回退服务或配置前遵循[变更与回滚](README.md#变更与回滚)，保留消息和消费位置。

## 7. 升级路径

按[响应与升级](README.md#响应与升级)通知值班工程师及受影响服务负责人。审计、吊销或租户边界异常时同步安全值班。

## 8. 事后

确认积压持续回落直至追平，核查对应分区的最老消息、处理时延和重投率。持续观察 30 分钟，记录时间线、影响范围和恢复证据。

## 9. 相关链接

[共同检查](README.md#共同检查) · [容量设计](../../../design/jetstream.md) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
