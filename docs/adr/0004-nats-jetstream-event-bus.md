---
status: 已接受
date: 2026-11-07
decision-makers: 仓库所有者 + 架构组
---

# ADR-0004 NATS JetStream 作为事件总线

## 背景与问题

平台的数据链路与服务协作都依赖消息总线（设计文档 §1、§5.4）：

- 上行：connector 收到的设备消息峰值 10 万 msg/s，需要持久化后交给 processor。
- 扇出：processor 产生的事件要同时交给 data-writer（每个存储一个消费者）、rule、alarm、command、ota 等多个消费方。
- 缓冲：TDengine 停机维护期间，总线要缓冲最多 24 小时的写入（设计文档 §9）。
- 请求-应答：下行指令要发往设备所在的具体 connector 节点（`iot.down.{node}`），并拿到回执。
- 协调：outbox relay、scheduler 分片、data 的 schema leader 需要选主与租约。
- 隔离：多租户场景下，每个服务只能访问自己的 subject。

问题：选用什么作为平台的消息总线，才能用尽量少的组件同时满足这些需求？

## 决策驱动因素

- 吞吐与延迟：峰值 10 万 msg/s；本机基线要求处理延迟 P99 < 1s（设计文档 §11）。
- 持久化与缓冲：文件存储、多副本，能承受 24 小时积压。
- 投递语义：至少一次，支持基于消息 ID 的去重；同时需要工作队列、兴趣保留、限量保留三种保留策略。
- 一站式能力：请求-应答与 KV（选主、租约）由同一组件提供，减少运维面。
- 运维与生态：单一二进制、官方 Helm Chart、Go 原生客户端；Apache-2.0 许可证。
- 安全隔离：按服务划分账号并做 subject 授权。

## 备选方案

- NATS 2.15 JetStream
- Apache Kafka
- Apache Pulsar
- RabbitMQ
- Valkey / Redis Streams

## 决策结果

选择：「NATS 2.15 JetStream」，因为它用一个组件同时提供持久化流、请求-应答、KV 和基于账号的 subject 授权，吞吐和延迟满足基线，运维成本明显低于 Kafka 和 Pulsar。

落地约定（详见设计文档 §5.4 与 [NATS 消息规范](../standards/messaging-nats.md)）：

1. **流与保留策略**：

   | Stream | Subject | 保留策略 |
   |---|---|---|
   | `UPLINK_{p}` | `iot.up.{p}` | WorkQueue，MaxAge 24h + MaxBytes |
   | `EVENTS_{p}` | `iot.evt.{p}.{type}.{tenant}.{pid}` | Interest，MaxAge 24h + MaxBytes |
   | `TRACE_{p}` | `iot.trace.{p}` | WorkQueue |
   | `DOMAIN` | `dom.{svc}.{entity}.{action}` | Limits 7d |
   | `TASKS` / `NOTIFY` / `AUDIT` | `task.{svc}.>` / `notify.>` / `audit.>` | WorkQueue |
   | `SINK_{分组}` | `sink.{tenant}.{target}` | WorkQueue |
   | `SUB` | `sub.{tenant}.{subscriptionId}` | Limits |
   | `DLQ` | `dlq.{svc}.>` | Limits 14d |

2. **分区**：`p = hash(deviceId) % P`，生产环境 P=8。同一设备固定落在同一分区，分区数决定并行度。调整 P 需要单独的迁移方案和 ADR。
3. **subject 不带设备级 token**：设备标识放在消息头和消息体里。数百万个设备级 subject 会让 subject 兴趣表和消费者过滤状态膨胀，也会在 subject 中暴露设备标识；消费者按分区、类型、租户、产品过滤即可。
4. **消息格式**：消息头为 CloudEvents 字段（`ce-id`=mid、`ce-type`、`ce-source`、`ce-time`、`ce-tenant`）+ `traceparent` + `Nats-Msg-Id`（值为 mid）；消息体为 protobuf（契约在 `api/proto/iot/event/v1`）。
5. **去重与幂等**：JetStream 按 `Nats-Msg-Id` 在流的去重窗口（`Duplicates`，默认 2 分钟）内去重。窗口之外的重投仍会到达消费者，因此**消费端必须幂等**，有副作用的消费者使用 inbox 去重（ADR-0008）。
6. **消费框架 `pkg/mq`**：pull 消费者批量拉取，用 MaxAckPending 做背压；NAK 带指数退避；超过 MaxDeliver 进入 DLQ；支持优雅 drain。
7. **core subject**：`iot.down.{node}` 下行请求-应答（回执 WRITTEN / NOT_SUBSCRIBED / NO_SESSION / RATE_LIMITED）、`iot.node.{node}.ctl` 节点控制、`iot.rpc.reply.{mid}` 同步调用应答、`rt.{tenant}.>` 实时推送。
8. **KV**：用于选主与租约，以 revision 做 fencing（outbox relay、scheduler 分片、data schema leader）。
9. **部署与安全**：生产 5 节点，流 R3；每个服务独立账号并做 subject 授权；KEDA 依据消费积压扩缩消费者。

主链路的流与消费关系：

```mermaid
flowchart LR
  CONN["connector / video"] -->|"iot.up.{p}"| UP[["UPLINK_p<br/>WorkQueue"]]
  UP --> PROC["processor"]
  PROC -->|"iot.evt.{p}.…"| EVT[["EVENTS_p<br/>Interest"]]
  PROC -->|"iot.trace.{p}"| TR[["TRACE_p<br/>WorkQueue"]]
  EVT --> WR["data-writer<br/>每个存储一个消费者"]
  TR --> WR
  EVT --> BIZ["rule / alarm / command / ota …"]
  SVC["管理面服务"] -->|"outbox relay"| DOM[["DOMAIN<br/>Limits 7d"]]
  WR -.->|"超过 MaxDeliver"| DLQ[["DLQ<br/>Limits 14d"]]
```

### 影响

**正面**

- 一个组件覆盖流式传输、请求-应答、KV 和多租户授权，组件数量和运维面最小。
- 延迟低、单一二进制，开发环境（compose）资源占用小。
- 文件存储 + R3 副本提供持久化缓冲，TDengine 维护期间数据不丢。
- Go 原生客户端（nats.go jetstream），OTel 上下文可以经消息头传播。

**负面**

- 只提供至少一次语义，去重窗口有限，所有消费者都必须幂等。缓解：`pkg/mq` 提供 inbox 去重，评审清单检查幂等。
- 单个流的吞吐有上限，需要分区；分区数一旦上线，调整成本高。
- 生态连接器少于 Kafka（没有 Kafka Connect 这类现成生态）。缓解：外部系统对接由 rule-sink 统一实现，其中包括 Kafka sink。
- 多分区、并行消费会打乱全局顺序。缓解：最新值、影子、状态分别以事件时间、version、epoch 判定新旧（设计文档 §5.8）。

### 确认方式

- P2 验收：本机 10 万连接 + 1 万 msg/s 持续 30 分钟零丢失，重投保持幂等，TDengine 宕机期间链路不阻塞（设计文档 §10）。
- 混沌测试：kill NATS 单节点，验证至少一次语义和自动恢复（设计文档 §11）。
- `pkg/mq` 的单元测试与集成测试（testcontainers 启动真实 NATS）。

## 各方案优缺点

### NATS 2.15 JetStream（选中）

- 优点：流、请求-应答、KV、账号隔离一体化；延迟低；部署简单；Apache-2.0。
- 中性：需要自行设计分区与 subject 规范（已在设计文档 §5.4 定义）。
- 缺点：只有至少一次语义；外部连接器生态较小。

### Apache Kafka

- 优点：吞吐极高，生态成熟（Connect、Streams），分区语义清晰。
- 缺点：没有原生的请求-应答和 KV，下行路由、选主、租约还要再引入其他组件；运维较重（JVM、KRaft 控制器、分区重分配）；消费组再均衡会造成停顿；逐条 NAK 退避和 DLQ 需要自行实现。
- 否决理由：组件更多、运维更重，且仍需额外组件补齐请求-应答与 KV。Kafka 保留为外部 sink 目标和测试对象。

### Apache Pulsar

- 优点：原生多租户、分层存储。
- 缺点：架构复杂（broker + BookKeeper + 元数据存储），Go 客户端成熟度较低，运维成本高。
- 否决理由：复杂度与团队规模不匹配。

### RabbitMQ

- 优点：路由灵活，生态成熟。
- 缺点：经典队列和仲裁队列不适合长时间、大积压的回放；Streams 能力较新；单队列吞吐有限；Erlang 运维栈。
- 否决理由：难以满足 24 小时缓冲与高吞吐的组合要求。

### Valkey / Redis Streams

- 优点：复用已有的 Valkey，接入简单。
- 缺点：数据在内存中，无法承受 24 小时积压；复制是异步的，故障切换时可能丢失已确认写入；消费组缺少内建的 NAK 退避与 DLQ。
- 否决理由：持久化和容量不满足要求。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §1、§3、§5.4、§5.6、§5.8、§9
- 规范：[NATS 消息规范](../standards/messaging-nats.md)、[可观测性规范](../standards/observability.md)
- 相关 ADR：[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0005 TDengine 作为时序存储](0005-tdengine-time-series-storage.md)、[ADR-0017 选用 Valkey 替代 Redis](0017-valkey-instead-of-redis.md)
- 改动记录：[0001 仓库初始化](../0001-bootstrap-repo-and-standards.md)
