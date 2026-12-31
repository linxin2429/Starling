# Runbook · IotMqConsumerNoAck

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，平台基础设施组与受影响服务负责人 |
| 严重级别 | critical |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 触发与恢复测试，未进行生产故障演练 |

## 1. 告警定义

```yaml
- alert: IotMqConsumerNoAck
  expr: |
    (stream_consumer:iot_mq_backlog_messages:max > 0)
    and (changes(stream_consumer:iot_mq_ack_floor:max[30s]) == 0)
    unless (
      max by (stream_name, consumer_name) (
        jetstream_consumer_last_ack_seconds{job="nats",account_name="IOT",is_consumer_leader="true",stream_name=~"DOMAIN|AUDIT|DLQ|TASKS|TIMERS|SCRIPT_RETRY|(UPLINK|EVENTS|TRACE)_[0-9]+|RULE_EXEC|NOTIFY|SUB|SINK_[a-z][a-z0-9-]*|INGEST_RECEIPTS|PROC_GUARD|PROC_PLAN_[0-9]+|TELEMETRY_RETRY"}
      ) < 30
    )
    unless on (stream_name, consumer_name) (stream_consumer:iot_mq_paused:min == 1)
  for: 10m
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "JetStream 消费者有积压且未确认"
    description: "{{ $labels.stream_name }} / {{ $labels.consumer_name }} 有 {{ $value }} 条未完成消息，已连续 10 分钟未观察到确认"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-consumer-no-ack.md"
```

## 2. 含义

同一 durable 持续有未完成消息，连续 10 分钟没有观察到确认。确认序号变化或近期确认会打断计时。首次投递前可能没有 last_ack_seconds，服务端的确认序号仍然可查。

## 3. 影响

消息可能没有被拉取，或者处理已被阻塞。超过保留窗口会丢失处理机会。吊销或停用事件滞后时需要立即确认网关防护和业务影响。

## 4. 严重级别与响应时限

critical 在 5 分钟内确认，目标 30 分钟内缓解。

## 5. 排查步骤

先检查 `stream_consumer:iot_mq_paused:min`。相同流和 durable 的全部活跃拉取者都暂停时，才抑制这条派生告警。混合版本中完全没有新指标的 durable 沿用旧指标判断。硬性容量、缺采集、离线及死信继续告警。按对应服务的熔断告警恢复依赖，恢复拉取后再次观察 10 分钟。

按告警的流与 consumer 查询服务端积压，核对最后投递、确认序号及服务实例状态。

```promql
stream_consumer:iot_mq_backlog_messages:max > 0
changes(stream_consumer:iot_mq_ack_floor:max[10m])
jetstream_consumer_last_ack_seconds{account_name="IOT",is_consumer_leader="true"}
sum by (consumer) (increase(iot_mq_consumer_ensure_errors_total[5m]))
sum by (consumer,result) (increase(iot_mq_messages_handled_total[5m]))
```

```bash
nats consumer info AUDIT iam-audit
nats stream info AUDIT
```

未投递多而在途为零时排查实例、授权和拉取。大量在途且反复投递时排查处理超时、数据库失败和同一消息反复 NAK。

## 6. 处置

1. 恢复消费者与 NATS 连接，核对 durable 名称、过滤条件和权限。应用版本异常时逐副本回退至兼容版本。
2. 处理下游连接耗尽或阻塞事务。发现永久错误时核对死信转入，禁止直接 ACK、重置游标或删除 durable。
3. 若涉及 apigw，按[领域消费者卡住](../apigw/iot-apigw-domain-consumer-stuck.md)核实吊销和租户状态。涉及审计时按[审计消费者处置](../iam/iot-iam-audit-consumer-lag-high.md)核对入库。

回退服务或配置前遵循[变更与回滚](README.md#变更与回滚)，保留消息和消费位置。

## 7. 升级路径

按[响应与升级](README.md#响应与升级)通知值班工程师及受影响服务负责人。审计、吊销或租户边界异常时同步安全值班。

## 8. 事后

确认处理结果恢复、确认序号推进且积压下降。若告警因消费者消失而解除，继续核实 durable 存在和实质性处理进度。持续观察 30 分钟，记录时间线、影响范围和恢复证据。

## 9. 相关链接

[共同检查](README.md#共同检查) · [容量设计](../../../design/jetstream.md) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
