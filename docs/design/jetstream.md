# P1 JetStream 业务流容量与告警

[MQ-10、MQ-73](../standards/messaging-nats.md) 的部署基线适用于 iam、apigw、product、device 与 pki。流的 subject、保留策略、去重窗口和分区约定仍以 [pkg/mq](../../pkg/mq/stream.go) 为准。业务消息格式、消费者与租户边界不变。

## 1. 单副本容量评估

本地 NATS 的 `max_file_store: 10GB` 对应 exporter 的 10,737,418,240 字节。单副本业务流预算 8 GiB，剩余 2 GiB 给选主 KV、存储开销和波动。下表按流量假设 × 时间 × 1.5 估算并向上取整。假设用于开发环境配置，生产上线前需用实际消息大小、突发流量和最长停机时间重新计算。

| 流 | 规划入流 | 覆盖时间 | 估算所需 | 默认 MaxBytes | 达到上限的行为 |
|---|---|---|---|---|---|
| DOMAIN | 2 KiB/s | 7 天 | 1,772 MiB | 2 GiB | 丢弃最旧领域事件，慢消费者可能出现缺口 |
| AUDIT | 8 KiB/s | 24 小时 | 1,013 MiB | 1 GiB | 拒绝新审计消息，发布方处理背压 |
| TASKS | 4 KiB/s | 24 小时 | 507 MiB | 512 MiB | 拒绝新任务 |
| DLQ | 256 B/s | 14 天 | 443 MiB | 512 MiB | 丢弃最旧死信，可能失去重放依据 |
| EVENTS_0 至 EVENTS_7 | 每分区 4 KiB/s | 24 小时 | 每分区 507 MiB | 每分区 512 MiB，合计 4 GiB | 拒绝新设备事件 |

- AUDIT 参考 [iam 审计写入估算](iam.md#12-容量评估) 的平均 5 条/秒、每条约 1.5 KB。EVENTS 参考 [device 状态事件](device.md#12-容量评估) 的稳态 12 条/秒，按每条 1 KiB、8 分区平均每分区 1.5 KiB/s，另留分区偏斜与重连尖峰余量。DOMAIN、TASKS 与 DLQ 为本地规划值，需用实测校准。
- WorkQueue 和 Interest 流按消费者停机时长估算。Limits 流即使消费者健康也会保留历史消息，按整个保留周期测算。MaxAge 是最长保留时间，写满可能更早触发丢弃或背压。
- 生产 R3 按各分区实际峰值及故障场景测算，至少为全部副本预留可用容量，并逐节点核对放置、重建、其他流及系统开销。以表中参数为例，三份副本合计预留 24 GiB 的业务流额度。新增数据面流之前重新评估总预算和维护窗口。

## 2. 部署与服务启动

```mermaid
flowchart TD
  A["iotctl nats init"] --> B{"分区和容量为正<br/>业务流之和未超预算"}
  B -->|否| F["报告原因并退出<br/>未修改资源"]
  B -->|是| C["只读查询全部目标流<br/>校验现有上限、用量、保留策略与存储"]
  C --> D{"预检全部通过"}
  D -->|否| F
  D -->|是| E["逐流复查并创建或更新<br/>再确保选主 KV"]
  E --> G["iotctl nats status<br/>只读核对参数与 MaxBytes"]
  G --> H["服务 VerifyStreams<br/>只校验约定的关键参数"]
```

[配置和升级步骤](../ops/iotctl.md#7-nats-jetstream-初始化)适用于全新环境和历史无上限流。部署工具拒绝调低已有正上限、设置小于现有用量的上限，或在流非空时缩短 MaxAge。服务启动沿用原有的只读校验，环境之间可以有不同的容量规划。选主 KV 仍由 `pkg/leader` 管理。

预检和更新使用独立的 JetStream 请求。迁移前暂停写入，特别是从无限容量迁移的 DOMAIN 与 DLQ。预检后的并发写入、节点资源不足或网络中断仍可能导致部分资源已更新。恢复后再次执行 `status` 和幂等的 `init`，保留已分配的较大上限。

## 3. 有效缓冲时长

[Prometheus 记录规则](../../deploy/observability/prometheus/rules/mq.rules.yaml) 每 15 秒取 `job="nats"` 下 IOT 账号的业务流 leader 样本，以 `stream_name` 合并重复采集端。消费者按独立的 `is_consumer_leader` 和 `(stream_name, consumer_name)` 聚合。选主 KV 及其临时消费者不纳入统计。

1. 剩余容量取 `max(MaxBytes - total_bytes, 0)`。零或负上限单独告警。
2. 每秒入流条数按最近 5 分钟的 `last_seq` 计算。该序号随写入增长，消息过期、确认和删除都不会回退。重建流时按计数器重置处理。
3. 估算的单条字节数取同一时间窗各次采集的 `total_bytes` 之和除以 `total_messages` 之和。采集间隔内全部消息都已消费时按 1 KiB/条估算。入流条数乘以上述大小得到估算字节速率。
4. `iot_mq_stream_buffer_seconds{stream}` 为剩余字节除以估算字节速率。有空间且零入流时为 `+Inf`，写满时始终为 0，Grafana 仅绘制有限值。持续 2 分钟低于 86,400 秒时告警，窗口依据[总体设计的 TDengine 维护安排](../architecture/platform-design.md)。

该指标假设消费者完全停顿。nats-exporter 缺少逐流入站字节计数，留存小消息偏多、突发大消息或快速确认会使估算偏差增大。维护前还需核对消息实际大小、最老消息年龄、MaxAge 和节点余量。例如已发布的旧消息可能先达到 MaxAge。没有采集样本时先检查 exporter 和流是否存在。

## 4. 监控入口

在 Grafana [基础设施看板](http://127.0.0.1:3000/d/iot-infra) 查看使用率、预计缓冲、各分区积压、入流、发布错误率和新增死信。积压同时计入未投递和已投递未确认的消息。确认序号不推进时还要核对上次确认时间，以便识别乱序确认。无确认的严重告警会抑制同一流、同一消费者的积压增长通知。

[消息值班手册](../ops/runbooks/mq/README.md)列出规则、响应时限和恢复检查。服务已有的死信告警保留来源与原因，流级规则补齐遗漏并处理突增。outbox 延迟与隔离由各服务负责。上述信号描述运维风险，服务可用性与时延 SLO 沿用各服务的定义。
