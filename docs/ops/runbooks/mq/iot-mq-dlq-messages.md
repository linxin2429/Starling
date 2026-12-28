# Runbook · IotMqDlqMessages

| 项目 | 内容 |
|---|---|
| 服务与负责人 | `mq`，平台基础设施组与受影响服务负责人 |
| 严重级别 | warning / critical |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-17，promtool 触发与恢复测试，未进行生产故障演练 |

## 1. 告警定义

```yaml
- alert: IotMqDlqMessages
  expr: |
    (stream:iot_mq_dlq_messages:increase5m < 10)
    > scalar(
      round(sum(increase(iot_mq_dlq_messages_total{consumer=~"iam-audit|apigw-dom-.*|device-.*|data-writer-tdengine|data-writer-cmdlog|data-writer-latest|data-dom-.*|data-task-.*|command-.*|connector-dom-(device|tenant)|rule-.*|alarm-.*|notify-.*"}[5m])))
      or vector(0)
    )
  for: 30s
  labels:
    severity: warning
    service: mq
  annotations:
    summary: "JetStream 有服务告警未覆盖的新增死信"
    description: "DLQ 近 5 分钟新增约 {{ $value }} 条，超过已监控服务报告的数量，请核对转入来源"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-dlq-messages.md"
- alert: IotMqDlqMessages
  expr: stream:iot_mq_dlq_messages:increase5m >= 10
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "JetStream 死信突增"
    description: "DLQ 近 5 分钟新增约 {{ $value }} 条，已达 10 条升级阈值，请确认受影响的消费者"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-dlq-messages.md"
```

## 2. 含义

按 DLQ 的末尾序号计算近 5 分钟新增量。服务告警未覆盖的新增持续 30 秒后预警，留出两个抓取周期对齐服务与 exporter。达到约 10 条时立即升级，便于区分单条永久错误与批量失败。

## 3. 影响

死信对应的业务处理未完成。审计落库、权限吊销、产品删除同步或状态更新可能出现缺口。DLQ 最长保留 14 天，写满后还可能提前淘汰。

## 4. 严重级别与响应时限

warning 在 30 分钟内确认，目标 4 小时内缓解。critical 在 5 分钟内确认，目标 30 分钟内缓解。

## 5. 排查步骤

先看各服务的消费者、原因和总量。若新增高于各服务计数之和，检查业务采集是否中断、服务是否在转入后重启。

```promql
stream:iot_mq_dlq_messages:increase5m
sum by (svc,consumer,reason) (increase(iot_mq_dlq_messages_total[5m]))
iot_mq_stream_buffer_seconds{stream="DLQ"}
```

```bash
nats stream info DLQ
nats stream subjects DLQ
```

在受控环境按来源和序号定位。将脱敏后的流、consumer、原序号、原因及时间记入事件记录，禁止复制原始消息体。

## 6. 处置

1. 先保护现有死信并限制异常生产源。检查最近契约变更、业务校验和下游故障。
2. 按[服务专属处置](README.md#outbox-与服务专属处置)核实受影响记录。涉及租户不匹配、越权或伪造时停止重放并交安全值班。
3. 修复根因并验证幂等后，按 MQ-59、MQ-60 走受审计的 data-api 处置流程。该入口未部署时保留记录并升级，禁止手工重新发布、删除或绕过业务校验。

回退服务或配置前遵循[变更与回滚](README.md#变更与回滚)，保留消息和消费位置。

## 7. 升级路径

按[响应与升级](README.md#响应与升级)通知值班工程师及受影响服务负责人。审计、吊销或租户边界异常时同步安全值班。

## 8. 事后

确认不再产生新死信并完成缺口清单，逐项核验补偿结果。告警窗口过去不会自动修复历史死信。持续观察 30 分钟，记录时间线、影响范围和恢复证据。

## 9. 相关链接

[共同检查](README.md#共同检查) · [容量设计](../../../design/jetstream.md) · [告警规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml) · [部署与升级](../../iotctl.md#7-nats-jetstream-初始化)
