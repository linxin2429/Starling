---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0008 存储提交点与幂等

## 背景与问题

上行链路依次经过 connector → NATS → processor → data-writer → TDengine / Valkey；此外还有领域事件、外部 sink 和北向 API 调用。链路上任何一环都可能重启、超时或重投：

- 如果「确认」发生在持久化之前，进程崩溃就会丢数据。
- 如果没有幂等，重投会造成重复写入和重复副作用，例如重复通知、重复下发指令。

设计文档 §1 的架构原则规定了「投递语义：至少一次 + 幂等 + 以事件时间为准」（原则 4）和「存储写入解耦」（原则 5）。

问题：每个环节的提交点（何时 ack）放在哪里？幂等靠什么保证？

## 决策驱动因素

- 零丢失：已确认的 QoS1 消息不能丢（P2 验收「零丢失」「重投保持幂等」）。
- 故障隔离：TDengine 故障不能拖住 Valkey 最新值和规则评估。
- 副作用可控：允许重复投递，但副作用只能发生一次。
- 延迟：PUBACK 增加的时延要可接受。
- 简单统一：全链路使用同一个幂等键，便于按 mid 排查全链路。

## 备选方案

- 逐段提交点 + 全链路 mid 幂等
- 跨系统 exactly-once（分布式事务 / 两阶段提交）
- 先 ack 后持久化
- 单个消费者写入全部存储
- 只依赖 NATS 的 `Nats-Msg-Id` 去重窗口

## 决策结果

选择：「逐段提交点 + 全链路 mid 幂等」，因为它在各系统都只提供至少一次语义的前提下，用「持久化之后再确认」保证不丢，用确定性的幂等键保证重复无害，并且每个存储可以独立失败、独立重试。

**提交点**

1. **connector**：收到设备的 QoS1 PUBLISH 后生成 mid（UUIDv7，ADR-0010），以 `Nats-Msg-Id = mid` 发布到 UPLINK；收到 JetStream PubAck 后才向设备回 PUBACK。QoS0 消息尽力而为。
2. **processor**：批量拉取 UPLINK → 解码、时间戳校验、物模型校验、标准化 → 发布 EVENTS / TRACE 并等待 PubAck → 经 `iot.down.{node}` 回复设备 → 最后 ack UPLINK。如果在 ack 之前崩溃，UPLINK 会重投，重新发布的事件使用相同的消息 ID。由一条上行派生的多条消息（例如拆分网关打包消息），其 ID 必须是确定性派生的，同一输入重放时得到相同 ID。
3. **data-writer**：每个存储一个独立的持久消费者（TDengine 写入、Valkey 最新值等），写成功后才 ack；失败时 NAK 并指数退避，超过 MaxDeliver 进入 DLQ。

**幂等**

1. **TDengine**：属性超级表按 (ts) 覆盖；`event`、`status_log`、`cmd_log`、`job_log`、`ota_log` 按 (ts, mid) 复合主键覆盖（ADR-0005）。
2. **Valkey 最新值**：按事件时间做 LWW（last-writer-wins），重放旧消息不会让最新值倒退。
3. **有副作用的消费者**（通知、指令下发、规则动作、外部 sink 等）：执行副作用前先经 `pkg/mq` 的 inbox 按（消费者, 消息 ID）去重。
4. **领域事件**：业务数据与 outbox 在同一个数据库事务中写入；relay 通过 NATS KV 租约选主，用 revision 做 fencing，发布时以 outbox 事件 ID 作为 `Nats-Msg-Id`。
5. **北向 API**：非幂等操作（创建、自定义方法）支持 `Idempotency-Key` 请求头（REST）或 `request_id` 字段（gRPC），在幂等窗口内重复请求返回首次结果。
6. **外部 sink**：出站请求带 `X-Iot-Message-Id`，接收方可据此去重。
7. **新旧判定**：不保证全局顺序；最新值、影子、在线状态分别以事件时间、version、epoch 判定新旧（设计文档 §5.8）。

上行链路的提交点：

```mermaid
sequenceDiagram
  participant D as 设备
  participant C as connector
  participant N as NATS JetStream
  participant P as processor
  participant W as data-writer
  participant T as TDengine
  D->>C: PUBLISH QoS1
  C->>N: 发布 UPLINK（Nats-Msg-Id = mid）
  N-->>C: PubAck
  Note over C,N: 提交点 ① UPLINK 持久化后才回 PUBACK
  C-->>D: PUBACK
  N->>P: 批量拉取 UPLINK
  P->>N: 发布 EVENTS / TRACE（确定性消息 ID）
  N-->>P: PubAck
  P-->>C: post_reply（iot.down.{node}）
  P->>N: ack UPLINK
  Note over P,N: 提交点 ② 事件持久化后才 ack UPLINK
  N->>W: EVENTS（每个存储一个消费者）
  W->>T: STMT2 批量写入，按 (ts) 或 (ts, mid) 覆盖
  T-->>W: 写入成功
  W->>N: ack
  Note over W,N: 提交点 ③ 存储写成功后才 ack，失败则 NAK 退避，超限进 DLQ
```

### 影响

**正面**

- 已确认的消息不会丢失；任何一环崩溃后，重投都是安全的。
- 存储之间相互隔离：TDengine 故障时 EVENTS 积压缓冲（最多 24 小时），Valkey 最新值与规则评估不受影响。
- mid 贯穿全链路，支持「按 mid 查全链路」与报文重放。
- 毒消息进入 DLQ，可以通过 data-api 查看、重放或丢弃。

**负面**

- 重复投递是常态，所有消费者都必须幂等，否则会出现重复副作用。缓解：`pkg/mq` 提供 inbox，评审清单逐项检查幂等。
- PUBACK 增加一次 JetStream 往返时延；QoS1 设备的单连接吞吐受 in-flight 窗口约束。
- inbox 去重记录与幂等结果需要存储空间，需设置 TTL。
- outbox relay 给领域事件引入亚秒级延迟。
- 派生消息 ID 必须确定性生成，实现时容易出错，需要用测试覆盖重投场景。

### 确认方式

- P2 验收：零丢失、kill -9 后无幽灵在线、重投保持幂等、TDengine 宕机期间链路不阻塞且恢复后补写完整（设计文档 §10）。
- 混沌测试：toxiproxy 注入延迟与分区，分别 kill connector、processor、NATS 单节点（设计文档 §11）。
- 单元测试：每个有副作用的消费者都有「同一消息投递两次只产生一次副作用」的用例。

## 各方案优缺点

### 逐段提交点 + 全链路 mid 幂等（选中）

- 优点：不丢、不重复副作用、存储隔离、可追踪。
- 缺点：每个消费者都要实现幂等，有一定心智负担。

### 跨系统 exactly-once

- 优点：语义最强。
- 缺点：NATS、TDengine、Valkey、外部 HTTP 系统之间没有可用的分布式事务协议；两阶段提交会显著增加延迟并降低可用性。
- 否决理由：技术上不可行。

### 先 ack 后持久化

- 优点：延迟最低，实现最简单。
- 缺点：进程崩溃会丢失已确认的数据，违背 QoS1 语义。
- 否决理由：不满足零丢失要求。

### 单个消费者写入全部存储

- 优点：消费者数量少，部署简单。
- 缺点：任一存储变慢或故障都会阻塞所有存储；重试一个存储会重复写入其他存储。
- 否决理由：违背「存储写入解耦」原则。

### 只依赖 NATS 去重窗口

- 优点：无需在消费端额外实现。
- 缺点：去重窗口有限（默认 2 分钟），窗口外的重投、DLQ 重放、outbox 重发都会造成重复；也覆盖不了外部副作用。
- 否决理由：只能作为第一道防线，不能替代消费端幂等。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §1、§5.4、§5.5、§5.6、§5.8、§10、§11
- 规范：[NATS 消息规范](../standards/messaging-nats.md)、[TDengine 规范](../standards/database-tdengine.md)、[API 设计规范](../standards/api-design.md)
- 相关 ADR：[ADR-0004 NATS JetStream 作为事件总线](0004-nats-jetstream-event-bus.md)、[ADR-0005 TDengine 作为时序存储](0005-tdengine-time-series-storage.md)、[ADR-0007 基于 mochi-mqtt 自研 MQTT 接入网关](0007-mqtt-gateway-on-mochi-mqtt.md)、[ADR-0010 UUIDv7 标识符](0010-uuidv7-identifiers.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
