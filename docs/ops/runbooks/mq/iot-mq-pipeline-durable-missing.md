# Runbook · IotMqPipelineDurableMissing

| 项目 | 内容 |
|---|---|
| 告警名称 | `IotMqPipelineDurableMissing` |
| 所属服务 | `mq`，NATS、消息生产者和消费端 |
| 严重级别 | critical |
| 负责人 | 消息总线服务负责人 |
| 值班组 | 平台值班 |
| 看板 | [IoT 平台 / 基础设施](http://127.0.0.1:3000/d/iot-infra)，UID `iot-infra` |
| 关联 SLO | 无 |
| 最后验证 | 2026-12-27，promtool 合成序列测试。生产演练未执行 |

## 1. 告警定义

```yaml
- alert: IotMqPipelineDurableMissing
  expr: |
    (
      label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"DOMAIN"} + 1, "consumer_name", "rule-alarm", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"DOMAIN"} + 1, "consumer_name", "rule-security", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"DOMAIN"} + 1, "consumer_name", "rule-notify", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"DOMAIN"} + 1, "consumer_name", "alarm-notify", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TIMERS"} + 1, "consumer_name", "rule-timer", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TIMERS"} + 1, "consumer_name", "alarm-timer", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TIMERS"} + 1, "consumer_name", "notify-timer", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TIMERS"} + 1, "consumer_name", "data-timer", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TASKS"} + 1, "consumer_name", "rule-task-publish", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TASKS"} + 1, "consumer_name", "rule-task-recompute", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TASKS"} + 1, "consumer_name", "alarm-task-export", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TASKS"} + 1, "consumer_name", "data-task-export", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"SUB"} + 1, "consumer_name", "rule-sub-index", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"NOTIFY"} + 1, "consumer_name", "notify-send", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"INGEST_RECEIPTS"} + 1, "consumer_name", "data-ingest-receipt", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"RULE_EXEC"} + 1, "consumer_name", "data-rule-exec", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"EVENTS_[0-9]+"} + 1, "consumer_name", "data-writer-tdengine", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"EVENTS_[0-9]+"} + 1, "consumer_name", "rule-eval", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"EVENTS_[0-9]+"} + 1, "consumer_name", "device-shadow", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"EVENTS_[0-9]+"} + 1, "consumer_name", "device-request", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"EVENTS_[0-9]+"} + 1, "consumer_name", "device-file", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"SINK_[a-z][a-z0-9-]*"} + 1, "consumer_name", "rule-sink-$1", "stream_name", "SINK_(.+)")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TELEMETRY_RETRY"} + 1, "consumer_name", "data-writer-tdengine-retry", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TELEMETRY_RETRY"} + 1, "consumer_name", "data-writer-latest-retry", "", "")
      or label_replace(0 * stream:iot_mq_limit_bytes:max{stream_name=~"TELEMETRY_RETRY"} + 1, "consumer_name", "rule-eval-retry", "", "")
    )
    and on () count(up{service=~"rule-eval|alarm|notify-api"})
    unless on (stream_name, consumer_name) stream_consumer:iot_mq_backlog_messages:max
  for: 2m
  labels:
    severity: critical
    service: mq
  annotations:
    summary: "业务流缺少必需的 durable 或确认样本"
    description: "{{ $labels.stream_name }} / {{ $labels.consumer_name }} 的缺失标志 {{ $value }} 已持续 2 分钟，必须核对原创建时间和过滤。"
    runbook_url: "docs/ops/runbooks/mq/iot-mq-pipeline-durable-missing.md"
```

## 2. 含义

业务流缺少必需的 durable 或确认样本。初始阈值来自[领域设计](../../../design/p3-operations.md)和[当班处置标准](../../../design/p3-operations.md#71-当班视图)。

## 3. 影响

流 leader 在线，目标 durable 的确认和待投样本不完整。Interest 流失去有效订阅时，后续发布可能无法保留。

## 4. 严重级别与响应时限

critical 由平台值班在 5 分钟内电话或 IM 确认，目标 30 分钟内缓解。

## 5. 排查步骤

先在看板核实告警时间、发布版本和抓取。先核查 IOT 账号的 leader 与 exporter，再比对原流的创建代次、保留策略和相关消费配置。

```promql
count by (stream_name,consumer_name) (jetstream_consumer_num_ack_pending{job="nats",account_name="IOT",is_consumer_leader="true"})
```

在 Loki 限定相同时间窗，按结构化字段关联对应服务。经 exemplar 定位 Tempo，再由追踪关联授权业务查询。

```logql
{service_name=~"rule.*|alarm|notify.*|processor|data.*|device"} | level=~"WARN|ERROR"
```

## 6. 处置

先核对 exporter 与仲裁。以原发布清单逐项比对 iotctl nats 的只读校验、流过滤和原 durable 创建时刻。确认丢失时立即限制相应发布端，保留来源证据，先查是否有不可覆盖的窗口，按原水位恢复。禁止空建消费者掩盖进度中断。

对 EVENTS，区分进程离线与 durable 丢失。仅进程离线且原创建时刻、过滤和待投仍可核对时，恢复兼容副本并复查接管。若 durable 丢失或身份不明，立即冻结相关发布、重放与下游派发，包括后台 outbox。保全剩余兴趣和原件，防止另一读者继续确认使消息被回收。逐分区记录最后可信前缀、冻结后的实际流尾和全部在途位置。禁止删流、修改保留头或清空确认位置。

从最后可信前缀的下一位到冻结实尾，按[接入证据](iot-mq-dlq-unconfirmed.md#原消息已经丢失时核对接入证据)核对 writer，另查 rule 及其他匹配消费者的独立接管记录。不能用同名重建、同 MID 的重复 PubAck 或其他读者的确认补位。无法核清时按[恢复流程](../../../design/p3-ingest-recovery.md)隔离未证旧代，登记损失和人工核准结果。来源与消费者身份、实测接管和批准边界全部核实后，按[升级手册](../../p3-upgrade.md)分阶段放行。

## 7. 升级路径

存在丢失或重复执行风险时立即通知上下游服务负责人。严重故障 15 分钟未缓解升级至消息总线服务负责人，30 分钟未缓解升级至架构组。

## 8. 事后

原流、过滤和 durable 连续性有独立证据，每项待投和已投待确认数都有样本，受控消息被正确接管。

至少再观察 30 分钟。记录首次发生、影响范围、原提交点数量、处置人和未结项。仅保存受控别名及摘要，工单不附载荷、凭据或收件资料。

## 9. 相关链接

[服务值班入口](README.md) · [升级与恢复](../../p3-upgrade.md) · [领域设计](../../../design/p3-operations.md) · [实际规则](../../../../deploy/observability/prometheus/rules/mq.rules.yaml)
