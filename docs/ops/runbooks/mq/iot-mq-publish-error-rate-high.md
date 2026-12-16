# Runbook · IotMqPublishErrorRateHigh

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，平台基础设施组与受影响服务负责人 |
| 严重级别 | warning |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 触发与恢复测试，未进行生产故障演练 |

## 1. 告警定义

```yaml
- alert: IotMqPublishErrorRateHigh
  expr: |
    (service_stream:iot_mq_publish_error_ratio:ratio5m > 0.05)
    and (service_stream:iot_mq_publish_errors:increase5m >= 3)
  for: 2m
  labels:
    severity: warning
    publisher: "{{ $labels.service }}"
    service: mq
  annotations:
    summary: "JetStream 发布错误率过高"
    description: "{{ $labels.service }} 发布到 {{ $labels.stream }} 的近 5 分钟错误率为 {{ $value | humanizePercentage }}，连续 2 分钟超过 5% 且至少失败 3 次"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-publish-error-rate-high.md"
```

## 2. 含义

按发布方和流族比较最近 5 分钟的失败次数与总尝试次数。失败率超过 5% 且至少失败 3 次，持续 2 分钟报警。成功次数来自收到 PubAck 的耗时直方图，全部失败时也能识别。低频单次失败由业务重试与日志跟踪。

## 3. 影响

可能出现领域事件、审计与状态传播延迟。relay 会保留待发布记录，永久失败可能隔离。同步审计发布还会影响需要审计的业务调用。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，目标 4 小时内缓解。出现拒写或数据丢失风险时立即升级。

## 5. 排查步骤

按发布方、流族与失败原因检查，结合连接、流的容量和 outbox 判断故障范围。

```promql
sum by (service,stream,kind) (increase(iot_mq_publish_errors_total[5m]))
service_stream:iot_mq_publish_error_ratio:ratio5m
min by (service) (iot_mq_connected)
max by (svc) (iot_mq_outbox_lag_seconds)
max by (svc) (iot_mq_outbox_dead_records)
```

```bash
iotctl nats status
nats stream report
```

`rejected` 优先核对容量与服务端限制，`no_responders` 核对流、subject 和权限，`timeout` 检查网络、磁盘与副本，`invalid` 核对事件头与业务契约。

## 6. 处置

1. 暂缓批量发布，恢复服务端连接和消费能力。流容量不足时按[缓冲不足](iot-mq-stream-buffer-low.md)处理。
2. 校正流配置或恢复发布身份所需的最小授权。发现事件不合规时回退或修复发布方。
3. 对照[各服务 outbox](README.md#outbox-与服务专属处置)检查隔离记录，确认幂等和原始业务状态后再处置。不得把发布超时当成未写入而更换消息 ID 盲目重试。

回退服务或配置前遵循[变更与回滚](README.md#变更与回滚)，保留消息和消费位置。

## 7. 升级路径

按[响应与升级](README.md#响应与升级)通知值班工程师及受影响服务负责人。审计、吊销或租户边界异常时同步安全值班。

## 8. 事后

确认成功发布计数重新增长，错误率下降，最老待发布记录的年龄及隔离数量回落。持续观察 30 分钟，记录时间线、影响范围和恢复证据。

## 9. 相关链接

[共同检查](README.md#共同检查) · [容量设计](../../../design/jetstream.md) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
