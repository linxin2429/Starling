# JetStream 业务流容量与告警

[MQ-10、MQ-73](../standards/messaging-nats.md) 的部署基线适用于 iam、apigw、product、device 与 pki（第 1 节），以及 P2 数据面的 connector、processor、data、command、scheduler（第 5 节）。流的 subject、保留策略、去重窗口和分区约定仍以 [pkg/mq](../../pkg/mq/stream.go) 为准。业务消息格式、消费者与租户边界不变。

> **P3 增量设计。** [P3 共享契约](p3-contracts.md) §6～§9 增加流与实际消费登记。[运行设计](p3-operations.md) 重算开发、M1 与 M10 分副本预算。P2 的 10 GiB 业务流预算和 `12GB` 节点配置不适用于 P3 全栈。[上行设计](p3-ingest.md)单列条件存储、控制流和凭证配额。P3 扩宽原写入者过滤，必须在放流前与 rule 同时建立 Interest。

## 1. 单副本容量评估

下表按流量假设 × 时间 × 1.5 估算并向上取整，合计 9.5 GiB。加上 P2 数据面流在本地默认环境的 480 MiB（第 5 节），业务流共 10,208 MiB，单副本业务流预算取 10 GiB，本地 NATS 的 `max_file_store` 取 12GB（对应 exporter 的 12,884,901,888 字节），余下 2 GiB 给选主 KV、存储开销和波动。现有部署文件为 `max_file_store` 10GB、预算 8 GiB、AUDIT 1 GiB，没有 UPLINK、TRACE、TIMERS、SCRIPT_RETRY，由 T2-17 改为本文取值。假设用于开发环境配置，生产上线前需用实际消息大小、突发流量和最长停机时间重新计算。

| 流 | 规划入流 | 覆盖时间 | 估算所需 | 默认 MaxBytes | 达到上限的行为 |
|---|---|---|---|---|---|
| DOMAIN | 2 KiB/s | 7 天 | 1,772 MiB | 2 GiB | 丢弃最旧领域事件，慢消费者可能出现缺口 |
| AUDIT | 20 KiB/s | 24 小时 | 2,531 MiB | 2.5 GiB | 拒绝新审计消息，发布方处理背压 |
| TASKS | 4 KiB/s | 24 小时 | 507 MiB | 512 MiB | 拒绝新任务 |
| DLQ | 256 B/s | 14 天 | 443 MiB | 512 MiB | 丢弃最旧死信，可能失去重放依据 |
| EVENTS_0 至 EVENTS_7 | 每分区 4 KiB/s | 24 小时 | 每分区 507 MiB | 每分区 512 MiB，合计 4 GiB | 拒绝新设备事件 |

- AUDIT 为 [iam 审计写入估算](iam.md#12-容量评估) 的平均 5 条/秒、每条约 1.5 KB，加 command 日均 10 条/秒、每条约 1.2 KB（每次下发写一条审计，[command 设计](command.md) 第 12 节）。持续下发 100 条/秒的压测期间，缓冲时长约 6 小时，会触发 24 小时阈值的告警，压测时静默。EVENTS 参考 [device 状态事件](device.md#12-容量评估) 的稳态 12 条/秒，按每条 1 KiB、8 分区平均每分区 1.5 KiB/s，另留分区偏斜与重连尖峰余量。DOMAIN、TASKS 与 DLQ 为本地规划值，需用实测校准。
- WorkQueue 和 Interest 流按消费者停机时长估算。Limits 流即使消费者健康也会保留历史消息，按整个保留周期测算。MaxAge 是最长保留时间，写满可能更早触发丢弃或背压。
- 生产 R3 按各分区实际峰值及故障场景测算，至少为全部副本预留可用容量，并逐节点核对放置、重建、其他流及系统开销。以表中参数为例，三份副本合计预留 28.5 GiB 的业务流额度。P2 数据面流的容量见第 5 节。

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
4. `iot_mq_stream_buffer_seconds{stream}` 为剩余字节除以估算字节速率。有空间且零入流时为 `+Inf`，写满时始终为 0，Grafana 仅绘制有限值。持续 2 分钟低于阈值时告警：EVENTS 为 1,800 秒（第 5 节），DOMAIN、AUDIT、TASKS、DLQ 为 86,400 秒，窗口依据[总体设计的 TDengine 维护安排](../architecture/platform-design.md)。告警分工：`IotMqStreamBufferLow` 只负责 DOMAIN、AUDIT、TASKS、DLQ 等 P1 业务流，EVENTS 只由 `IotDataEventsBufferLow`（service: data）告警。EVENTS 的 1,800 秒是目标阈值，现有规则仍以 86,400 秒覆盖 EVENTS；规则的修改、单元测试与 runbook 由 T2-17 完成（[P2 数据面共享契约](data-plane.md) §16.17）。

该指标假设消费者完全停顿。nats-exporter 缺少逐流入站字节计数，留存小消息偏多、突发大消息或快速确认会使估算偏差增大。维护前还需核对消息实际大小、最老消息年龄、MaxAge 和节点余量。例如已发布的旧消息可能先达到 MaxAge。没有采集样本时先检查 exporter 和流是否存在。

## 4. 监控入口

在 Grafana [基础设施看板](http://127.0.0.1:3000/d/iot-infra) 查看使用率、预计缓冲、各分区积压、入流、发布错误率和新增死信。积压同时计入未投递和已投递未确认的消息。确认序号不推进时还要核对上次确认时间，以便识别乱序确认。无确认的严重告警会抑制同一流、同一消费者的积压增长通知。

[消息值班手册](../ops/runbooks/mq/README.md)列出规则、响应时限和恢复检查。服务已有的死信告警保留来源与原因，流级规则补齐遗漏并处理突增。outbox 延迟与隔离由各服务负责。上述信号描述运维风险，服务可用性与时延 SLO 沿用各服务的定义。

## 5. P2 数据面流

P2 验收在本机压测环境运行 10 万连接、1 万 msg/s，数据面流按 [P2 数据面共享契约](data-plane.md) §13 设置容量。消息大小含约 400 B 的 CloudEvents 头：UPLINK、EVENTS 每条约 1 KiB，TRACE 每条约 0.5 KiB，TIMERS 每条约 0.9 KiB（防抖到期消息携带断开信封）。

| 流 | 规划入流 | 压测环境 MaxBytes | 依据 | 达到上限的行为 |
|---|---|---|---|---|
| UPLINK_0 至 UPLINK_7 | 1 万条/秒，约 10 MiB/s | 每分区 1.5 GiB，合计 12 GiB | processor 停顿约 20 分钟 | 拒绝新上行，connector 回 0x83 或断开 |
| EVENTS_0 至 EVENTS_7 | 约 1.11 万条/秒，约 10.8 MiB/s（含 `batch/post` 按时间组与事件点拆出的事件） | 每分区 3.5 GiB，合计 28 GiB | TDengine 宕机约 44 分钟（验收要求 30 分钟，设计要求不少于 40 分钟） | 拒绝新设备事件，背压传到 processor 与设备 |
| TRACE_0 至 TRACE_7 | 1 万条/秒，约 5 MiB/s | 每分区 512 MiB，合计 4 GiB | TDengine 熔断或 data-writer-trace 停顿时保留最近约 13 分钟 | 丢弃最旧追踪记录，不阻塞主链路；不纳入 TDengine 宕机「补写完整」的范围 |
| TIMERS | 稳态 < 100 条/秒，重连尖峰 1700 条/秒，约 1.5 MB/s | 1 GiB | 不分区；所属服务的消费者全部停止、持续以尖峰速率写入时约可缓冲 12 分钟，10 万设备的一次重连尖峰约 90 MB | 拒绝新到期消息，定时器留在 scheduler 的 PG 中，退避后重发 |
| SCRIPT_RETRY | 平时为 0；一个 script-runner 池不可用时约 500 条/秒，约 0.5 MiB/s；租户过载时另有该租户的转存 | 2 GiB | 单池不可用 30 分钟约 1 GiB（含 1.2 倍余量）；没有租户过载时，两个池同时不可用也覆盖约 30 分钟；租户过载的转存不超过容量的一半（[processor 设计](processor.md) 第 6.8 节） | 拒绝新的转存，processor 按整体故障暂停拉取 UPLINK，全部租户停顿 |

- 连同第 1 节的 DOMAIN、AUDIT、TASKS、DLQ，业务流合计约 52.5 GiB，压测环境 NATS 的 `max_file_store` 至少 64 GB；三副本时每个副本同样预留（MQ-07）。
- 有效缓冲时长告警阈值按流区分：EVENTS 为 1,800 秒（TD-36，低于 30 分钟即无法覆盖 TDengine 宕机验收），由 `IotDataEventsBufferLow` 单独告警，`IotMqStreamBufferLow` 排除 EVENTS；DOMAIN、AUDIT、TASKS、DLQ 沿用 86,400 秒。UPLINK、TRACE、TIMERS、SCRIPT_RETRY 纳入记录规则时的阈值由 T2-17 按上表的设计停顿时长确定，不沿用 86,400 秒：
  - TIMERS 建议 600 秒：规则按 5 分钟平均入流估算，60 秒的重连尖峰下估算值仍在 3,000 秒以上，只有持续以接近尖峰的速率写入，或积压占去大部分容量时才触发；
  - SCRIPT_RETRY 由 `IotProcessorScriptRetryBufferLow` 告警，阈值 10 分钟且剩余容量低于 45%。
- 本地默认环境为单副本，用于开发、e2e 与 `smoke` 场景（约 6 条/秒）。DOMAIN、AUDIT、TASKS、DLQ、EVENTS 取第 1 节的值；数据面流按 100 条/秒估算，合计 480 MiB：

  | 流 | 本地默认 MaxBytes | 缓冲时长 |
  |---|---|---|
  | UPLINK_0 至 UPLINK_7 | 每分区 32 MiB，合计 256 MiB | 约 43 分钟 |
  | TRACE_0 至 TRACE_7 | 每分区 16 MiB，合计 128 MiB | 约 43 分钟 |
  | TIMERS | 32 MiB | 10 条/秒约 1 小时 |
  | SCRIPT_RETRY | 64 MiB | 100 条/秒全部转存约 11 分钟 |

- 生产容量由 P5 按同一公式重算：MaxBytes = 峰值字节速率 × 目标缓冲时长 × 1.2，目标缓冲时长不少于 TDengine 维护窗口的 1.5 倍（TD-04），并按压测实测的消息大小校准。
