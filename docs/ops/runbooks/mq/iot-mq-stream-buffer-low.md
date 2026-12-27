# Runbook · IotMqStreamBufferLow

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
- alert: IotMqStreamBufferLow
  expr: iot_mq_stream_buffer_seconds{stream=~"DOMAIN|AUDIT|TASKS|DLQ"} < 86400
  for: 2m
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "JetStream 业务流的预计缓冲不足 24 小时"
    description: "{{ $labels.stream }} 按近 5 分钟入流估算仅余 {{ $value | humanizeDuration }}，连续 2 分钟低于维护窗口"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-stream-buffer-low.md"
```

## 2. 含义

在消费者停止的假设下，剩余容量按最近 5 分钟的预计入流计算，不足 24 小时且持续 2 分钟。该窗口仅适用于 DOMAIN、AUDIT、TASKS 和 DLQ。EVENTS 由 [IotDataEventsBufferLow](../data/iot-data-events-buffer-low.md) 单独告警。

## 3. 影响

DOMAIN、DLQ 满时会淘汰最旧记录。AUDIT、TASKS 满时拒绝新消息，可能使审计、异步任务或 outbox 堆积。MaxAge 到期也可能先于容量耗尽。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，目标 4 小时内缓解。出现拒写或数据丢失风险时立即升级。

## 5. 排查步骤

从看板定位最低缓冲的分区，对照剩余字节、估算入流和消息年龄。

```promql
sort(iot_mq_stream_buffer_seconds)
stream:iot_mq_remaining_bytes:min
stream:iot_mq_ingress_bytes:rate5m
topk(10, stream_consumer:iot_mq_backlog_messages:max)
```

```bash
nats stream info AUDIT
nats consumer report AUDIT
nats stream report
```

核对是否刚发生批量写入。窗口内一直没有留存时按 1 KiB/条估算，需用发布方实测大小复核。若同时触发[节点存储告警](../infra/iot-infra-nats-jetstream-storage-high.md)，先核对总空间。

## 6. 处置

1. 暂缓停机维护或批量导入，必要时限制异常来源。写满或即将淘汰未处理记录时直接升级。
2. AUDIT、TASKS 优先恢复消费。DOMAIN 和 DLQ 的确认不会释放 Limits 记录，优先保护历史记录和扩容。
3. 确认磁盘、副本和账户配额后提高单流上限及预算，按升级手册执行初始化与校验。禁止通过缩短 MaxAge 或清空数据排障。

回退服务或配置前遵循[变更与回滚](README.md#变更与回滚)，保留消息和消费位置。

## 7. 升级路径

按[响应与升级](README.md#响应与升级)通知值班工程师及受影响服务负责人。审计、吊销或租户边界异常时同步安全值班。

## 8. 事后

恢复正常流量后确认缓冲回到 24 小时以上，并复查最老消息仍在保留窗口内。不能仅凭限流后入流为零判断恢复。持续观察 30 分钟，记录时间线、影响范围和恢复证据。

## 9. 相关链接

[共同检查](README.md#共同检查) · [容量设计](../../../design/jetstream.md) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
