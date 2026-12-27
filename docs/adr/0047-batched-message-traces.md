---
status: 已接受
date: 2026-12-26
decision-makers: 仓库所有者 + 架构组
---

# ADR-0047 同一处理批次的报文追踪按租户合并为一条消息，减少 NATS 的消息量

## 背景与问题

processor 对每条 `PUBLISH` 信封发布一条 `MessageTrace` 到 `TRACE_{p}`，由 `data-writer-trace` 写入 `msg_log`（共享契约 D13）。TRACE 是三副本的 WorkQueue 流：每条追踪都要经过一次发布、三个节点各自写入 Raft 日志与流文件、一次投递、一次确认与确认的复制。

每秒 1 万条上行时，三个 NATS 节点合计用去约 10 核，是数据链路中占用最大的组件。UPLINK、EVENTS、TRACE 三类流的消息量大致相同，追踪约占 NATS 消息量的四分之一（[0196](../0196-data-plane-throughput-optimization.md) §2.6），而它是辅助数据，消费者只做批量写入。CPU 用满时发布确认出现 50～200 毫秒的停顿，拉高全部上行的处理时延。

问题：怎样在保留每条上行追踪记录的前提下，降低追踪对 NATS 的占用？

## 决策驱动因素

- 每条 `PUBLISH` 信封仍须有一条 `msg_log` 记录，字段与查询方式不变。
- 租户隔离：`ce-tenant` 仍须等于消息体中每条记录的租户。
- 重投与重复处理不产生重复行，也不丢失其他信封的追踪。
- 不引入新的组件与持久化状态，不推迟主链路的确认。

## 备选方案

- A：processor 把同一处理批次的追踪按（分区, 租户）合并为一条消息。
- B：TRACE 改为单副本。
- C：processor 直接写 TDengine。
- D：按比例抽样，只记录部分上行。

## 决策结果

选择：「方案 A」。它不改变每条上行都有追踪记录这一要求，把追踪的消息数从每秒约 1 万条降到几百条，改动限于追踪的生产方与唯一的消费方。

落地约定：

1. **消息体**：新增 `iot.event.v1.MessageTraceBatch`，含 1～1024 条 `MessageTrace`。ce-type 为 `iot.device.message.traced.v2`，取代 `iot.device.message.traced.v1`；P2 尚未发布，不保留 v1 的生产与消费。
2. **合并范围**：同一次 `HandleBatch` 中（分区, 租户）相同的追踪合并为一条，保持处理次序。编码后超过 64 KiB（MQ-24 的建议值）时拆成多条；单条追踪自身超过时单独成为一条。不为凑批而等待。
3. **标识**：`ce-tenant` 为共同的租户，`ce-time` 取第一条的 `receive_time`。`ce-id` 与 `Nats-Msg-Id` 由全部 mid 按次序确定性派生（MQ-28）：只有一条时等于它的 mid，多条时为 `idgen.Derive(第一条的 mid, 全部 mid 的 CRC-32)`。组成相同的重复发布由去重窗口吸收；组成不同时标识不同，不会因为第一条相同而丢掉其余追踪。
4. **链路**：只有一条时沿用信封的 `traceparent`，多条时使用本批的 span，它已链接到各条信封。
5. **消费**：`data-writer-trace` 逐条校验并展开。一条无效只丢弃该条并计数；任一条需要重试时整条消息重投，`msg_log` 按 (ts, mid) 覆盖，重写结果相同。全部无效时按永久失败处理。
6. **投递参数**：一条消息最多展开约 200 行，`MaxBatch` 由 1000 调整为 64，使一批的行数与内存占用仍与原来相当。
7. `ConnectionTrace` 不变，连接事件逐条产生，没有可合并的批次。

```mermaid
sequenceDiagram
  autonumber
  participant P as processor
  participant T as TRACE_p
  participant W as data-writer-trace
  participant D as TDengine iot_trace
  P->>P: 一批信封处理完成，按（分区, 租户）分组
  P-)T: MessageTraceBatch（ce-type v2，1～1024 条）
  T->>W: 拉取
  W->>W: 逐条校验租户、分区与字段，展开为行
  W->>D: 批量写入 msg_log，(ts, mid) 覆盖
  W->>T: 全部写入后确认一次
```

### 影响

**正面**

- 追踪的发布、复制、投递与确认次数降为原来的几十分之一，每条追踪约 400 字节的消息头也只出现一次。
- `data-writer-trace` 的确认数与在途消息数同步下降。

**负面**

- TRACE 写满丢弃最旧消息、或一条消息超过投递次数时，一次丢失的是一组追踪。追踪是辅助数据，丢失只计数，与原有承诺一致。
- 按单条消息观察 TRACE 流时，需要解开一层才能看到具体的 mid。

### 确认方式

- 单元测试：分组、拆分、标识派生与逐条校验；同一批中部分无效、部分失败时的确认结果。
- 集成测试：经 NATS 与 TDengine 写入后，每条信封都能按 mid 查到，重投后行数不变。
- 10 万连接、每秒 1 万条的压测比较 NATS 的消息量与 CPU。

## 各方案优缺点

### A 按批次与租户合并

- 好，因为每条记录都保留，契约变化只涉及一个生产方与一个消费方。
- 好，因为合并的边界就是已有的处理批次，不增加等待与缓存。
- 坏，因为丢失的粒度由一条变为一组。

### B TRACE 改为单副本

- 好，因为只改流配置，省去复制与两份存储。
- 坏，因为一个节点停止时，它承载的分区无法写入追踪，直到节点恢复；节点磁盘损坏时未写入的追踪丢失。
- 坏，因为发布、投递与确认的次数不变，只省去一部分开销。

### C processor 直接写 TDengine

- 好，因为完全不经过 NATS。
- 坏，因为违反 processor 不直接写业务存储的边界，TDengine 不可用时追踪没有缓冲。

### D 抽样

- 好，因为实现最简单。
- 坏，因为不能再按 mid 查询任意一条上行的处理结果，不满足需求。

## 更多信息

- 相关 ADR：ADR-0008（提交点与幂等）、ADR-0010（UUIDv7）、ADR-0020（设备上行提交）。
- 契约：[P2 数据面共享契约](../design/data-plane.md) D13、§6.2～§6.4；[消息规范](../standards/messaging-nats.md) 第 6、9 节。
