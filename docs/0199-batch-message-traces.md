# 0199 同一处理批次的报文追踪合并为一条消息

| 项目 | 内容 |
|---|---|
| 编号 | 0199 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [ADR-0047](adr/0047-batched-message-traces.md)、[吞吐分析与优化](0196-data-plane-throughput-optimization.md) §2.6、[数据面共享契约](design/data-plane.md) D13 |

## 一、计划

### 1.1 背景与目标

10 万连接、每秒 1 万条上行时，两台设备的 CPU 接近用满，其中三个 NATS 节点约占 10 核。每条上行产生 UPLINK、EVENTS、TRACE 各一条三副本消息，追踪约占 NATS 消息量的四分之一。CPU 排队使发布确认周期性停顿，处理 P99 停在 1.3～3.2 秒。

目标：每条 `PUBLISH` 信封仍有一条 `msg_log` 记录，TRACE 的消息数降到原来的十分之一以下。

### 1.2 范围

- 做：`iot.event.v1.MessageTraceBatch` 契约与 `iot.device.message.traced.v2`；processor 按批合并发布；data-writer-trace 逐条校验、展开写入并合并确认结果；消费参数、测试与设计文档。
- 不做：`ConnectionTrace`、`msg_log` 表结构、按 mid 查询的接口、TRACE 流的保留与副本配置。

### 1.3 方案要点

设计取舍与落地约定见 ADR-0047。实现要点：

- `HandleBatch` 在全部分组处理完成后，按输入次序把本批的追踪一次交给 `Notifier.Trace`。命中自身去重记录的重投仍不产生追踪。
- 发布端按（分区, 租户）分组，编码后超过 64 KiB 或 1024 条时拆分。名额不足、发布失败时，`iot_processor_best_effort_errors_total{kind="trace"}` 按丢失的条数累加。
- 消费端把每次投递展开为多条记录，写入结果按记录计入指标，再归并为一次确认：任一条需要暂停或重试时整条消息重投；全部无效才按永久失败处理。
- `data-writer-trace` 的 `BatchSize` 与 `MaxBatch` 都为 64，`MaxAckPending` 为 576。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | processor、data-writer |
| API / proto | 新增 `iot.event.v1.MessageTraceBatch`，`MessageTrace` 字段不变 |
| 数据库 / 迁移 | 无 |
| 事件契约 | `iot.device.message.traced.v2` 取代 `v1`，消息体改为 `MessageTraceBatch` |
| 配置 / 部署 | `data-writer-trace` 消费参数调整；processor 与 data 须一起升级 |

### 1.5 风险与回滚

- 两端版本不一致时，消费端不识别另一版本的消息体，追踪按无效丢弃并计数，上行与时序数据不受影响。P2 尚未发布，没有存量消息需要兼容。
- 一次丢失的粒度由一条变为一组，仍按条数计入指标。
- 回滚：两个服务一起退回上一版本。

### 1.6 验证方式

- processor：分组、拆分、标识派生、名额不足与失败时的计数；真实 NATS 上每条信封都有追踪。
- data：批内部分无效、租户或分区不一致、部分重试时的确认结果；经 NATS 写入 TDengine 后逐条可查，重投后行数不变。
- 10 万连接、每秒 1 万条压测，比较 NATS 的消息量与 CPU，结果写入 0196。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/adr/0047-batched-message-traces.md` | 决策与落地约定 |
| 新增 | `services/processor/internal/data/trace.go`、`trace_test.go` | 分组、拆分、标识派生与发布；失败按条数计数 |
| 新增 | `api/testdata/events/iot.device.message.traced.v2.binpb` | v2 样例 |
| 修改 | `api/proto/iot/event/v1/trace.proto` 与生成代码 | 新增 `MessageTraceBatch` |
| 修改 | `api/events_sample_test.go` | 登记 v2；v1 历史样例仍可解码（TEST-37） |
| 修改 | `pkg/mq/event.go` | `CETypeMessageTraced` 改为 v2 |
| 修改 | `services/processor/internal/biz/{ports,pipeline,dedup}.go` | 全部分组处理完成后一次交出本批的追踪 |
| 修改 | `services/processor/internal/data/notify.go` | 移除逐条发布的 `Trace` |
| 修改 | `services/data/internal/service/{ingest,ingest_decode,ingest_trace,dlq_payload}.go` | 一次投递展开为多条记录，逐条校验，归并为一次确认；死信内容按 v2 解码 |
| 修改 | `services/data/server/consumers.go` | `data-writer-trace` 的 `BatchSize`、`MaxBatch` 为 64，`MaxAckPending` 为 576 |
| 修改 | processor、data 的单元与集成测试 | 覆盖合并、拆分、部分无效与归并确认；按 mid 在合并消息中查找追踪 |
| 修改 | `docs/design/{data-plane,data,processor}.md`、`docs/standards/{messaging-nats,database-tdengine}.md`、`docs/adr/README.md` | 契约、消费参数与派生规则 |

### 2.2 与计划的偏差

- 发布端只按 64 KiB 拆分，不检查条数。每条追踪至少约 150 字节，一条消息不会达到契约的 1024 条上限。

### 2.3 验证结果

- processor、data、api 单元测试通过；`make ci BASE=feat/p2` 通过。
- 集成测试：processor 的 `internal/data`、`server` 与 data 的 `server` 全部通过，含合并消息经 NATS 写入 TDengine 后逐条可查、同组一条无效时其余照常写入、重投后行数不变。
- 10 万连接、每秒 1 万条压测（0196 §2.8）：TRACE 由每秒约 9900 条降到 669 条，平均每条含 15 条追踪；接入提交 P50 由 17～25 毫秒降到 7～8 毫秒，处理 P50 由 220～410 毫秒降到 62～74 毫秒，追踪没有丢失计数。

### 2.4 遗留问题与后续事项

- 处理 P99 仍为 1.4～2.2 秒，由脚本消息的补处理决定，见 0200 与 0201。
