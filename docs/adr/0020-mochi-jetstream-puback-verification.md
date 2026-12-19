---
status: 已接受
date: 2026-12-19
decision-makers: 仓库所有者 + 架构组
---

# ADR-0020 mochi-mqtt 在 JetStream 确认后回 PUBACK、平台自建会话接管与下行回执（技术验证①结论）

## 背景与问题

ADR-0007 选定 mochi-mqtt v2.7.9 作为 MQTT 协议引擎，集群语义（会话注册表、epoch、跨节点踢线、下行请求-应答）由平台实现；ADR-0008 规定 QoS1 上行的提交点是「JetStream PubAck 之后才回 PUBACK」。这些决策都没有经过实测，设计文档 §10 把它列为 P0 技术验证①（[0004 项目交接](../0004-project-handoff.md) §3.5.1）：

1. 在 `OnPublish` 钩子中同步等待 JetStream PubAck 后才回 PUBACK 是否可行，对吞吐与延迟的影响多大（并发客户端数、payload 大小，同步等待 / 不等待 / 批量异步）；
2. JetStream 不可用时设备的实际行为（不回 PUBACK → 设备重发 → `Nats-Msg-Id` 去重），能否证明零丢失与幂等；
3. 两个 broker 实例共享 Valkey 会话注册表、经 NATS 节点 subject 传递踢线指令（epoch 用 INCR、写入用 Lua CAS），能否保证同一 ClientId 只保留最新 epoch 的会话，包括并发上线竞态；
4. QoS1 下行能否用 `OnQosComplete` 产生「已送达」回执；
5. mochi 上游的维护状态，是否需要 fork 到 `third_party/`。

本 ADR 记录实测结果与结论。结论**支持** ADR-0007（嵌入 mochi、集群语义由平台实现）与 ADR-0008（QoS1 提交点），并补充落地约定。

**本 ADR 部分取代 ADR-0007**：只替换 ADR-0007「落地约定」第 3 条中「上线时用 INCR 生成 epoch」这一项。Valkey 故障切换时可能丢失少量写入（ADR-0017），单纯的 INCR 计数器在数据丢失后会从小值重新开始；而 device 按 epoch 合并状态事件，要求 epoch 对同一设备单调递增，包括 Valkey 数据丢失之后（device 设计 D-N-1）。epoch 改为按本 ADR 落地约定 4 以「计数加一」与时间下限中的较大值生成。ADR-0007 的其余决策（适配层隔离、版本固定与 fork 方式、会话注册表由 connector 唯一写入并以 Lua CAS 写入会话、跨节点踢线、clean start、节点租约、下行请求-应答、提交点与防护）不变，ADR-0007 仍为「已接受」。ADR-0008 不受影响。

问题：在 mochi v2.7.9 之上，QoS1 提交点、JetStream 故障时的零丢失与幂等、跨节点会话接管（含会话注册表故障与数据丢失）、下行回执这几项平台语义能否成立？需要哪些约定与上游补丁，fork 怎样维护？

## 决策驱动因素

- 正确性：已确认（PUBACK）的上行不丢；重复无害（ADR-0008）；同一设备任何时刻只有一个有效会话，状态以 epoch 判定新旧（设计文档 §5.8）。
- 注册表故障：Valkey 故障切换可能丢失少量写入（ADR-0017）。注册表不可用或数据丢失时，不能出现同一设备的双会话，epoch 不能回退，也不能在一个对账周期内成批断开在线设备。
- 性能：单节点约 8 万连接、P2 验收 1 万 msg/s 持续 30 分钟（ADR-0007）；网关单连接的上报速率（协议规范 4.8、11.6 节）。
- 协议合规：MQTT 3.1.1 / 5.0 的确认、原因码与报文标识符规则；平台不跨连接保持会话（clean start）。
- 可维护性：上游停滞，补丁要少且可审查，上游变化要有人定期跟踪；业务代码不依赖 mochi 类型（ADR-0007 适配层）。

## 备选方案

**上行提交方式**

- A1 同步提交：钩子内等待 PubAck，mochi 随后回 PUBACK
- A2 批量异步提交：钩子异步发布后返回 `ErrRejectPacket`，PubAck 到达后由适配层按接收顺序写 PUBACK
- A3 不等待：异步发布后立即回 PUBACK

**提交失败时**

- B1 否定确认：MQTT 5 回 PUBACK / PUBREC 0x83，MQTT 3.1.1 断开；设备在应用层重发（协议规范 4.8 节现行约定）
- B2 不回 PUBACK、保持连接，等设备重发

**mochi 版本**

- C1 直接使用 v2.7.9，靠钩子规避缺陷
- C2 fork v2.7.9 到 `third_party/mochi-mqtt`，打最小补丁
- C3 跟随上游未发布的 `release/2.8.0` 分支

## 决策结果

选择：上行提交「A2 批量异步（QoS1）+ A1 同步（QoS2）」、失败处理「B1 否定确认」、会话接管按下文落地约定实现（注册表不可用时拒绝上线，对账在条目缺失或 epoch 小于本连接时按 epoch 计数器自愈，epoch 带时间下限），mochi 采用「C2 fork 到 `third_party/mochi-mqtt`」（P2 实现 connector 时执行）。理由：

- A2 与 A1 的提交语义完全相同（PUBACK 都在 PubAck 之后），单连接吞吐是 A1 的约 11 倍；A3 的 PUBACK 不代表已持久化，违背 ADR-0008。
- B2 在 clean start 语义下不会触发协议层重发（实测见下文），报文卡在设备的在途窗口或直接丢失；B1 经故障注入验证零丢失，节点重试由 JetStream 按 `Nats-Msg-Id` 去重，设备重发造成的重复有界、由 processor 去重。
- 原型在不修改 mochi 的情况下实现了全部验证项，但 mochi v2.7.9 有两处会损坏 inflight 状态的缺陷：入站与在途下行报文标识符相同（QoS1 可以用钩子规避，已验证；**QoS2 入站无法用钩子规避**），以及发送配额耗尽时暂存的下行延迟写出后被删出 inflight（只能在适配层绕开，见实测结果四），都需要改代码。上游最后一次发布为 2025-03-01，`release/2.8.0` 分支未发布且只修了 QoS1 的一半；修复第二处缺陷的社区 PR #564 已关闭且未合并，上游没有可用的修复（见下文上游维护状态），因此选择 C2。

### 验证环境

| 项目 | 内容 |
|---|---|
| 原型 | `test/spike/mqtt`（mochi-mqtt v2.7.9 + 平台钩子，`pkg/mq` 发布，go-redis v9.23.0），`make spike-mqtt` 运行 |
| 依赖 | testcontainers 启动 `nats:2.15.2`（`-js`，单节点、单副本、文件存储）与 `valkey/valkey:8.1.11` |
| 设备 | paho.golang v0.23.0（MQTT 5）、paho.mqtt.golang v1.5.1（MQTT 3.1.1）；基准用自写的最小 MQTT 3.1.1 客户端 |
| 故障注入 | 节点与 NATS 之间的可控 TCP 代理：黑洞（双向丢弃，请求超时）、丢回包（请求到达、PubAck 丢失） |
| 主机 | WSL2，AMD Ryzen 7 9800X3D（16 线程）、30 GB 内存，Docker 29.8，本机回环网络 |

```mermaid
flowchart LR
  subgraph proc["测试进程"]
    D["paho 3.1.1 / 5.0 客户端<br/>基准用原始客户端"]
    A["节点 A：mochi v2.7.9 + 钩子"]
    B["节点 B：mochi v2.7.9 + 钩子"]
    X["故障代理"]
  end
  N["NATS 2.15.2 JetStream<br/>UPLINK_{p}"]
  V["Valkey 8.1.11<br/>会话注册表"]
  D --> A
  D --> B
  A --> X --> N
  B --> N
  A <--> V
  B <--> V
  N -- "iot.node.{node}.ctl / iot.down.{node}" --> A
  N -- "iot.node.{node}.ctl / iot.down.{node}" --> B
```

### 实测结果一：提交方式对吞吐与延迟的影响

每格运行 2 秒；窗口为每个客户端不等 PUBACK 连续发送的条数；延迟为 PUBLISH 写出到收到 PUBACK。`none` 为不写 JetStream 的基线。完整矩阵（3 种客户端数 × 3 种 payload × 4 种方式，另加窗口为 1 的延迟组）由 `make spike-mqtt` 输出，下表摘自第一次完整运行；第二次运行除下文注明的一格外，各格差异在 ±20% 以内。

| 客户端 | payload（B） | 窗口 | none | nowait | sync | pipelined |
|---|---|---|---|---|---|---|
| 1 | 256 | 1 | 9727 条/秒，p50 0.08 ms | 7033，0.13 ms | 1747，0.55 ms | 1639，0.58 ms |
| 1 | 128 | 32 | 44392，p50 0.27 ms | 25791，1.19 ms | 2186，14.52 ms | 24573，1.20 ms |
| 1 | 8192 | 32 | 41169，0.56 ms | 16592，1.87 ms | 2007，15.89 ms | 14488，2.13 ms |
| 10 | 1024 | 32 | 341181，0.53 ms | 67130，4.52 ms | 18452，17.29 ms | 71505，4.23 ms |
| 100 | 256 | 1 | 586838，0.13 ms | 229070，0.24 ms | 60873，1.56 ms | 65718，1.42 ms |
| 100 | 128 | 32 | 632077，4.23 ms | 234335，13.04 ms | 72442，44.01 ms | 189273，16.20 ms |
| 100 | 1024 | 32 | 548497，4.17 ms | 166352，18.58 ms | 68165，46.60 ms | 161544，19.40 ms |
| 100 | 8192 | 32 | 303613，2.19 ms | 71406，43.79 ms | 47921，66.36 ms | 74468，42.76 ms |

结论：

1. **同步提交的代价是一次 PubAck 往返**：单连接窗口为 1 时，sync 比基线多约 0.47 ms（单副本、本机）。mochi 在每个连接的读循环中串行处理 PUBLISH，sync 的单连接吞吐被限制在约 `1 / PubAck 往返`（实测约 2000 条/秒），与窗口无关；窗口越大，排队延迟越大（窗口 32 时 p50 约 15 ms）。
2. **批量异步消除了单连接瓶颈**：pipelined 单连接窗口 32 时 24573 条/秒（sync 的 11 倍），延迟与 nowait 相当，但 PUBACK 仍在 PubAck 之后。窗口为 1 时两者相同（没有可流水的报文）。
3. **多连接时 sync 可以水平扩展**：100 个连接、窗口 1 时 sync 达 60873 条/秒（p50 1.56 ms），远超 P2 的 1 万 msg/s 验收值；百万在线设备的典型上报频率下，单连接吞吐不是瓶颈，瓶颈在网关这类高频连接。
4. **大报文时瓶颈在 JetStream 写入**：8 KB × 100 连接时 pipelined（74468）与 nowait（71406）持平，约 600 MB/s。第二次运行同一格遇到存储写入停顿（WSL2 上持续约 600 MB/s 写入时的磁盘回写）：sync / pipelined 的 p99 升到约 2.2 秒、吞吐降到 2.2～3.5 万条/秒，但没有丢失——背压经 PUBACK 传回设备。
5. **nowait 不可取**：PUBACK 不代表已持久化。上述存储停顿中，nowait 有 924 条已回 PUBACK 的报文因异步发布在途上限（4096）满而发布失败（已确认 144453 条，UPLINK 中只有 143529 条），即**已确认的消息直接丢失**，不需要节点崩溃；吞吐收益在大报文或批量异步下也不明显。
6. 以上为单副本数据。三副本流的 PubAck 往返更长（协议规范 4.8 节按 2～5 ms 推算），sync 的单连接上限相应降到 200～500 条/秒，pipelined 的优势更大；P2 压测在三副本集群上复测。

### 实测结果二：JetStream 不可用时的零丢失与幂等

8 台设备（4 台 MQTT 5、4 台 3.1.1）各发送 150 条 QoS1 上报；期间依次注入三种故障再恢复（以节点计数器变化推进，不依赖固定时长）：「丢回包后快速恢复」（某次尝试已持久化但 PubAck 丢失、节点进入重试退避时立即恢复，重试在提交时限内到达 JetStream）、黑洞（请求超时）、丢回包（持续到节点放弃提交）。节点按 B1 处理失败，设备以相同 `id` 与内容在应用层重发。

| Nats-Msg-Id | 上行报文 | UPLINK 条数 | 按（设备、id、摘要）去重后 | 重复 | 节点重试 | PubAck 重复 | 0x83 | 3.1.1 断开 | 设备重发 |
|---|---|---|---|---|---|---|---|---|---|
| mid（设计约定） | 1200 | 1213 | 1200 | 13 | 72 | 8 | 8 | 8 | 16 |
| 内容摘要（对照） | 1200 | 1200 | 1200 | 0 | 72 | 16 | 8 | 8 | 16 |

- **零丢失**（用例断言）：两种方式下每台设备的 150 条都在 UPLINK 中。
- **节点重试由 `Nats-Msg-Id` 去重**（用例断言 PubAck 重复 > 0）：「丢回包后快速恢复」阶段，已持久化但 PubAck 丢失的消息以同一 `Nats-Msg-Id` 重试，JetStream 返回 `Duplicate`，流中只有一条，设备只收到一次 PUBACK（mid 方式 8 次，内容摘要方式另含设备重发命中的 8 次）。单元测试 `TestUplinkAckLostDeduplicated` 在进程内 NATS 上单独验证同一路径。
- **设备重发造成的重复有界**（用例断言）：内容摘要方式下 UPLINK 条数等于逻辑报文数，设备重发也被 JetStream 去重；mid 方式下设备重发是一条新的上行、得到新的 mid，丢回包阶段已持久化的报文因此产生 13 条重复，且重复数不超过设备重发次数（16），全部需要 processor 按（deviceId、method、报文 id、摘要）去重（协议规范 4.9 节）。表中「按（设备、id、摘要）去重后」恰好 1200 条只说明重发内容逐字节相同，幂等的依据是上面两条。
- **内容摘要作为 `Nats-Msg-Id` 不采用**：它在 2 分钟去重窗口内消除了设备重发造成的重复，但窗口之外（设备按 11.8 节退避最长 120 秒，加上离线补传）仍需 processor 去重；它还破坏「`Nats-Msg-Id` = mid」的追踪约定（MQ-26、MQ-27）。processor 去重是必需的，内容摘要只能减少重复，收益不足以改变约定。

不回 PUBACK（B2）时的设备行为（网络闪断都由节点断开连接模拟，客户端不发送 DISCONNECT）：

| 客户端 | 同一连接上重发 | 连接保持时 | 节点断开后重连 |
|---|---|---|---|
| paho.golang v0.23.0（MQTT 5，Clean Start=0、Session Expiry 1 小时，重连时复用同一份客户端会话状态，即 autopaho 的做法） | 否 | 发布一直等待，在途窗口被占用 | 平台总是回 Session Present=0（不跨连接保持会话），paho 处理 CONNACK 时据此清空会话状态（MQTT 5.0 3.2.2.1.1 节 Session Present），不重发：报文丢失（除非应用层重发） |
| paho.mqtt.golang v1.5.1（3.1.1，cleanSession=1） | 否 | token 一直未完成（心跳正常，连接不会断） | 开启自动重连时，重连后重发在途报文（DUP=1）——这是 paho 的非规范行为，规范要求 cleanSession=1 时丢弃 |

结论：B2 的「设备重发」只在 MQTT 3.1.1 + paho 自动重连 + 连接恰好断开时偶然成立，不能作为平台语义。维持协议规范 4.8 节的 B1。

### 实测结果三：跨节点会话接管

原型以 INCR 生成 epoch，下表为原型的实测值；落地约定 4 的 epoch 脚本同样是一次 Valkey 往返，不改变时延的量级。

| 场景 | 次数 | 结果 | p50（ms） | p99（ms） | 最大（ms） |
|---|---|---|---|---|---|
| 跨节点接管：CONNECT → CONNACK（含 INCR、Lua CAS、踢线请求-应答） | 100 | 全部成功 | 2.45 | 3.31 | 3.37 |
| 跨节点接管：CONNECT → 旧连接收到 0x8E | 100 | 全部被踢（服务端在写 CONNACK 之前完成踢线） | 1.79 | 2.54 | 2.72 |
| 并发上线竞态（每轮 10 个连接同时上线，两节点交替） | 30 轮 | 每轮恰好 1 个连接存活，且是 epoch 最大的连接；Lua CAS 失败被拒 108 次 | — | — | — |
| 踢线指令丢失 + 周期对账（间隔 200 ms） | 1 | 对账后旧连接被断开 | 197 | — | — |

上线与接管的交互（本节点的旧会话直接断开，不经 NATS；epoch 按落地约定 4 生成）：

```mermaid
sequenceDiagram
  autonumber
  participant D2 as 设备（新连接）
  participant B as 节点 B
  participant V as Valkey
  participant A as 节点 A
  participant D1 as 设备（旧连接）
  D2->>B: CONNECT
  B->>V: Lua：e = max(计数器 + 1, TIME 微秒值)，写回计数器
  B->>B: 本地登记会话（待定，epoch=e）
  B->>V: Lua CAS：e 大于已登记 epoch 才写入
  alt Valkey 出错，或写入失败（已有更大的 epoch）
    B-->>D2: CONNACK 0x88（3.1.1 为 0x03）
  else 写入成功，旧会话在节点 A
    V-->>B: 旧节点 A、旧 epoch
    B->>A: iot.node.a.ctl 踢线（e），请求-应答，超时不阻塞
    A->>A: epoch 小于 e 的本地会话标记为已取代
    A->>D1: DISCONNECT 0x8E（3.1.1 直接关闭）
    A->>V: Lua CAS 删除（旧 epoch 已不是当前值，不删除）
    A-->>B: kicked
    B-->>D2: CONNACK 0x00
    B->>V: 复核：注册表 epoch 仍为 e
  end
```

验证中发现并已在原型中处理的问题：

1. **mochi 的本地会话接管与 epoch 顺序冲突**：mochi 以 ClientId 为键，后执行 `inheritClientSession` 的连接接管先执行的连接，与 epoch 大小无关；并发竞态下 epoch 较小的连接可能把较大的踢掉。处理：在 `OnConnect` 中把 mochi 客户端 ID 改写为连接级唯一的 `{clientId}#{epoch}`，同一 ClientId 的接管全部由注册表与踢线决定（本节点直接断开，跨节点经 NATS）。
2. **踢线早于连接建立**：踢线指令可能在旧连接写入注册表之后、CONNACK 之前到达。处理：生成 epoch 之后、CAS 之前先在本地登记待定会话；踢线把待定会话标记为已取代，`OnSessionEstablished` 中检查标记并断开；CONNACK 之后再复核注册表一次。
3. **踢线指令是至多一次的 core 消息**：丢失时旧连接不会断开。处理：周期对账（本地会话与注册表比对，pipeline 批量读取），实测在一个对账周期内断开。注册表条目缺失、epoch 小于本连接与读取出错时的规则见落地约定 4。
4. **mochi 在 CONNACK 写失败时不回调 `OnDisconnect`**：会话会残留在本地表与注册表。处理：对账同时清理「连接已关闭但仍登记」的会话（单元测试覆盖）。
5. **断开时只删除自己的 epoch**：用 Lua CAS 删除，被接管的旧连接断开时不会误删新会话；epoch 计数器独立于会话 hash，删除会话后 epoch 仍单调递增；Valkey 数据丢失后的单调性由落地约定 4 的时间下限保证。会话 hash 与计数器使用相同的 hash tag（`iot:sess:{clientId}`），Valkey 集群下落在同一个槽。
6. **mochi 对 3.1.1 客户端也写 DISCONNECT 报文**：`DisconnectClient` 不区分协议版本。处理：3.1.1 直接关闭连接（协议规范 11.7 节）。

### 实测结果四：QoS1 下行与「已送达」回执

`OnQosPublish`（报文类型为 PUBLISH 时）记录「连接 + 报文标识符 → 下行 mid」，`OnQosComplete` 收到设备的 PUBACK / PUBCOMP 时产生回执；下行经 `iot.down.{node}` 请求-应答投递，应答 `DeliveryAck`（`WRITTEN` / `NOT_SUBSCRIBED` / `NO_SESSION` / `RATE_LIMITED` / `EXPIRED` / `ERROR`）。单元测试验证 `WRITTEN` 在设备确认前返回、回执只在设备 PUBACK 之后产生。

问题一：mochi v2.7.9 用同一个 inflight 表保存入站与出站报文标识符（MQTT 2.2.1 节规定两者相互独立）。设备在确认下行之前发布了同号的 QoS1 上行时，`processPublish` 删除在途下行，并以 PUBACK 调用 `OnQosComplete`（与下行确认无法区分）；设备随后真正的 PUBACK 被忽略，发送配额泄漏 1。设备采用「先发布应答、后确认指令」的常见写法、两侧报文标识符计数器相同（长连接上计数器回绕后必然周期性相同）时实测：

| 冲突规避 | 计划下行 | 已投递（WRITTEN） | 回执 | 提前（错误）回执 | 报文标识符冲突 | 配额停滞 |
|---|---|---|---|---|---|---|
| 开启 | 200 | 200 | 200 | 0 | 200 | 0 |
| 关闭 | 200 | 10 | 10 | 10 | 10 | 1 |

关闭规避时，每次冲突产生一个设备尚未确认的错误回执；设备 Receive Maximum 为 10，泄漏 10 次后发送配额永久为 0，mochi 把后续下行暂存在 inflight 且再也等不到写出时机，下行永久停滞（原型撤回暂存的报文并回 `ERROR`，表中「配额停滞」列）。

问题二：发送配额（设备的 Receive Maximum）耗尽时，mochi v2.7.9 不写出 QoS1 / QoS2 下行，而是以 `Expiry=-1` 暂存在 inflight；之后任何入站报文（PUBACK、PINGREQ……）处理完、配额大于 0 时，`processPacket` 末尾经 `NextImmediate` 写出一条暂存报文，**随即把它从 inflight 删除并扣减配额**。于是设备对这条报文的 PUBACK 被 `processPuback` 忽略：没有回执，配额永久泄漏 1。这条路径在正常的配额耗尽（设备 Receive Maximum 条下行未确认，没有任何泄漏）时就会触发；若接入节点对暂存的下行回 `ERROR`，它仍会在设备确认之前的下行后被写出，命令服务据 `ERROR` 重试会让设备执行两次。单元测试 `TestDownlinkQuotaRecovers` 复现：Receive Maximum 为 2，第 3 条下行被暂存，设备确认第 1 条后它被写出，之后的下行因配额泄漏而再被暂存。

规避（原型已实现）：接入节点按 `OnQosPublish` / `OnQosComplete` 维护每个连接未确认的下行数（mochi 先归还配额再回调 `OnQosComplete`，这个计数不会比 mochi 更乐观），达到设备的 Receive Maximum 时直接回 `RATE_LIMITED`，不把报文交给 mochi；若 mochi 仍然暂存（配额已因问题一等缺陷泄漏），立即把暂存报文从 inflight 删除并回 `ERROR`。两种情况下回 `RATE_LIMITED` / `ERROR` 的下行之后都不会被写出（`TestDownlinkQuotaRecovers`、`TestPacketIDCollision` 断言）。删除与 `NextImmediate` 之间仍有极小的竞态窗口（只在配额已泄漏时出现），只能由 fork 补丁消除。

规避（QoS1）：`OnPacketRead` 中把同号的在途下行从 inflight 暂存出来，`OnPacketProcessed` 中放回；`OnQosComplete` 忽略正在处理的入站报文的完成。**QoS2 入站无法规避**：mochi 在 inflight 中以同一个标识符保存 PUBREC 直到收到 PUBREL，在途下行无处放回；期间设备对同号下行的 PUBACK 会把这条 PUBREC 当作下行确认删除（`processPuback` 不检查类型），随后的 PUBREL 得到 PUBCOMP 0x92（Packet Identifier not found）。只能修改 mochi。

### 上游维护状态（2026-12-19 核实）

| 项目 | 状态 |
|---|---|
| 最新发布 | v2.7.9（2025-03-01），之后没有新版本 |
| 主干 `main` | 停在 v2.7.9 的提交 `5b7f94bd`（2025-03-01） |
| `release/2.8.0` 分支 | 头提交 `3b7c3e69`（2026-09-08），领先 `main` 88 个提交（2026-01-05～2026-09-08），未发布；包含报文标识符冲突的部分修复（只修 QoS1） |
| 仓库 | 未归档，MIT 许可证，打开的 issue 与 PR 共 106 个 |
| 2026-11 以来的社区反馈 | #561～#580：以 `release/2.8.0` 为目标的 PR #563（会话移除）、#564（问题二的修复）于 2026-12-18 关闭且未合并；以 `main` 为目标的 PR #561、#573 未合并；其余为 v2.7.9 的缺陷与合规问题报告，均未处理 |
| 结论 | 发布停滞约 21 个月，上游没有可用的问题二修复；按 ADR-0007 落地约定第 2 条 fork 到 `third_party/` |

与 fork 相关的上游条目：

| 条目 | 上游状态 | 与本 ADR 的关系 |
|---|---|---|
| #562 关闭中的连接在清理时删除同 ID 的新客户端 | issue，打开 | 已由客户端 ID 改写为 `{clientId}#{epoch}` 规避（实测结果三问题 1） |
| #564 暂存的下行写出后仍保留在 inflight | PR，关闭且未合并 | 必需补丁 2 的参考实现 |
| #569 暂存报文第一次发送带 DUP=1 | issue，打开 | 与问题二同在暂存路径；connector 不让 mochi 暂存下行，打补丁 2 时一并核对 |
| #565 MQTT 3.1.1 帧与 CONNECT / CONNACK 合规问题（附 `DecodeLength` 补丁，Remaining Length 超过 4 字节仍被接受） | issue，打开 | 公网报文可触发，评估是否列为必需补丁 |
| #575 Keep Alive 不小于 43691 时 `refreshDeadline` 溢出 uint16 | issue，打开 | 公网报文可触发，评估是否列为必需补丁 |
| #568 / #573 入站 Receive Maximum 窗口占满时 QoS0 PUBLISH 被 0x93 拒绝 | issue 打开 / PR 未合并 | A2 推迟 PUBACK、延长入站窗口的占用，评估是否列为补丁 |
| #566 `retainPath` 数据竞争等其余条目 | 打开 | 按月分诊（落地约定 6） |

### 落地约定（P2 connector-mqtt）

1. **上行提交**：QoS1 默认批量异步（A2）：钩子异步发布到 `UPLINK_{p}` 后返回 `ErrRejectPacket`，PubAck 到达后按接收顺序写出 PUBACK（0x00）；单连接在途上限默认 256，达到上限时阻塞该连接的读循环形成背压，且不超过服务端 Receive Maximum（1024）。QoS2 在钩子内同步提交（A1），成功返回 `CodeSuccessIgnore`。QoS0 异步发布不等待。所有上行在 broker 内不路由（协议规范 3.4 节）。
   - connector 按 MQ-02 只经 `pkg/mq` 发布，不直接调用 JetStream 句柄。P2 connector 的前置任务在 `pkg/mq` 的发布器上增加逐条异步发布接口：返回 PubAck future，发布前校验标准头，发布耗时指标、span 与发布错误计数在 future 完成时记录，并能区分「达到在途上限」这类错误。
   - 节点上全部 MQTT 连接共用 NATS 连接的 `AsyncMaxPending`（`pkg/mq` 默认 4096）。connector 另设节点级在途上限（信号量，不超过 `AsyncMaxPending`），满时阻塞当前连接的读循环形成背压，不让发布撞上 nats.go 的上限（撞上时 nats.go 先等待约 200 ms 再报错）。无论哪种情况，PUBACK 都只在收到 PubAck 之后写出。
2. **提交失败**：提交时限内以同一条消息（同一 `Nats-Msg-Id` = mid）重试；仍失败时 MQTT 5 QoS1 回 PUBACK 0x83、QoS2 由钩子写 PUBREC 0x83，3.1.1 关闭连接（B1），设备在应用层重发。NATS 消息规范 MQ-54 中 connector 的背压行为以本条为准。
   - 默认值：提交时限 5 秒，单次尝试 1 秒，重试退避 100 ms。提交时限必须远小于 UPLINK 的去重窗口（2 分钟，`pkg/mq` 的流定义），节点重试才能被 JetStream 去重；调整任一方时同步检查另一方。
   - mochi 的 `Hooks.OnPublish` 对每个错误码都以 ERROR 级别记录日志，故障期间会刷屏，fork 中降为 DEBUG 并由 connector 自己按采样记录。
3. **去重分层**：JetStream 去重窗口吸收节点重试；processor 以（deviceId、method、报文 id、摘要）为键在 10 分钟窗口内尽力去重设备重发（协议规范 4.9 节）；存储层按 (ts) / (ts, mid) 覆盖：按 (ts) 覆盖的属性数据对窗口外的设备重发同样幂等，按 (ts, mid) 覆盖的事件类数据只吸收同一 mid 的重投，窗口外的设备重发可能留下重复记录。`Nats-Msg-Id` 继续等于 mid。
4. **会话接管**：按上文时序实现；Lua CAS 失败的连接回 CONNACK 0x88（3.1.1 为 0x03，协议规范 2.10 节）；mochi 客户端 ID 改写为 `{clientId}#{epoch}`；CONNACK 后复核注册表；对账周期默认 30 秒；踢线请求超时默认 2 秒，失败不阻塞上线。
   - **epoch 生成**：一段 Lua 脚本读取 epoch 计数器 c 与 Valkey `TIME`，取 e = max(c + 1, `TIME` 的微秒值)，写回计数器后返回 e；所有生成 epoch 的场景（MQTT 上线、HTTP / CoAP 认证、子设备登录、LwM2M Register 与队列模式唤醒）都使用这段脚本。时间下限保证 Valkey 主从切换丢失写入或数据被清空后，新的 epoch 仍大于 device 已存的 epoch，状态事件不会被判为过期（device 设计 D-N-1）。epoch 因此是微秒量级的整数（int64），相邻会话的 epoch 可以大幅跳变。剩余风险：主从切换后新主节点的时钟落后于旧主节点时，若计数器同时丢失、设备又在这段时钟偏差之内完成重连，新 epoch 可能不大于已存值，该会话的状态事件被判为过期；时钟偏差由 NTP 限制在毫秒级，发生时由 device 的过期状态事件指标告警发现（device 设计故障表「epoch 回退」）。
   - **注册表不可用**：CONNECT 时生成 epoch 或 Lua CAS 出错（Valkey 不可用、超时）一律拒绝上线，回 CONNACK 0x88（3.1.1 为 0x03），不做只在本地登记的放行。已建立的连接不受影响；Valkey 恢复（Cluster 主从切换为秒级）后，设备按协议规范 11.8 节退避重连即可上线。
   - **对账规则**：对账读取出错时跳过本轮，不断开任何连接。注册表条目是本节点、本 epoch 时正常；条目 epoch 大于本连接时，本连接已被取代，断开（0x8E）。条目缺失或 epoch 小于本连接时（不论条目属于哪个节点），在同一段 Lua 中先读 epoch 计数器：计数器大于本连接的 epoch，说明有更新的连接取代过它（例如踢线指令丢失、新连接随后断开并删除了自己的条目），断开；计数器缺失或不大于本连接的 epoch（数据丢失或回退），用本连接的会话覆盖该条目，并把计数器置为 max(计数器, 本连接 epoch)。epoch 单调递增，比本连接 epoch 小的条目只可能来自数据丢失或回退，不会来自更新的会话。对账触发的断开按节点分批限速（与摘流共用分批断开），注册表数据异常时不会在一个周期内成批断开本节点的连接。
   - **被取代连接的隔离**：已标记为被取代、尚未断开的旧连接（接管窗口内）被隔离：它的上行在 `OnPublish` 中既不提交也不确认（设备在新连接上按未确认重发；不在 ACL 中拒绝，否则 MQTT 5 设备收到 PUBACK 0x87 可能当作永久失败而放弃重发），`OnACLCheck` 对它的读检查返回 false，使按主题扇出的下行与新订阅都不会落到旧连接上（原型已实现，单元测试 `TestSupersededConnectionIsolated`）。下行只写给 epoch 最大的会话；P2 若改为直接写目标连接而不经主题扇出，读检查仍保留作为兜底。跨节点的踢线指令到达旧节点之前，旧连接的上行仍会进入 UPLINK：它们是设备真实发出的数据，信封带 `epoch` 与 `connection_id`，processor 不按 epoch 丢弃，只用于排障与审计。
5. **下行**：回执由 `OnQosPublish` / `OnQosComplete` 产生，需区分入站完成；connector 自行限制单设备下行在途数不超过设备的 Receive Maximum，超出回执 `RATE_LIMITED`，不让 mochi 暂存报文（暂存的报文会在配额恢复后被写出并删出 inflight，见实测结果四问题二）。
   - 回 `RATE_LIMITED` / `ERROR` 的下行保证没有写入设备连接：`RATE_LIMITED` 由命令服务延后重试；`ERROR` 是否重试由命令服务按 `detail` 决定（发布失败、发送配额耗尽等暂时性原因可以重试，主题不在设备允许范围、请求无法解析等永久性原因不重试、指令直接失败）。已回 `WRITTEN` 但没有产生「已送达」回执的下行不能安全重试。
   - 「已送达」回执目前没有事件契约：P2 冻结契约时在 `UplinkKind` 中追加 `UPLINK_KIND_DELIVERED`（兼容变更），由 processor 转为指令状态事件（事件类型与 payload 一并定义），并登记 ce-type（MQ-71）。节点控制消息的 subject `iot.node.{node}.ctl` 已登记（NATS 消息规范第 4 节）；原型的消息体用 `structpb.Struct`，P2 定义 proto（如 `iot.connector.v1.NodeControl`）并登记 ce-type。
6. **mochi fork**（C2）：P2 开始实现 connector 时，把 v2.7.9（`5b7f94bd`）源码复制到 `third_party/mochi-mqtt`，保留 MIT 许可证与版权声明。
   - **记录与回馈**：`third_party/mochi-mqtt/README.md` 记录基线版本与全部补丁（DEP-50）；补丁逐个写改动记录并带测试，同时向上游提 PR（DEP-51）。
   - **模块接入**：fork 保留上游的 go.mod（模块路径 `github.com/mochi-mqtt/server/v2` 与上游的 `go` 指令），不加入 `go.work`。AGENTS.md §3.1 的工作区模块规则（模块路径、`go` 版本一致、依赖矩阵）只约束工作区模块，不适用于 fork；按工作区模块逐个执行的 lint、单元测试与覆盖率门禁也不包含 fork。go.mod 中 require 了 mochi 的每个模块（`services/connector`、`apps/allinone`、`test`）都带同一条指向 `third_party/mochi-mqtt` 的 `replace`（DEP-25）：工作区模式下 go 命令合并各模块的 `replace`，全部模块统一解析到 fork；`GOWORK=off` 下的 tidy 与镜像构建（构建上下文按 `replace` 收集本地目录）同样使用 fork。archcheck 校验 require 了 mochi 的模块都带这条 `replace`。fork 自带的测试与 fuzz 测试（含种子语料）由单独的 `make test-third-party` 以 `-race` 运行，该目标纳入 `make ci` 与 CI 的 test 作业。`test/spike/mqtt` 随之编译到 fork 上：打补丁的同一份改动记录把断言 v2.7.9 缺陷的用例（关闭规避时的错误回执与配额停滞、暂存报文被删出 inflight）改为断言修复后的行为，作为补丁的回归测试；本 ADR 的表格保留 v2.7.9 上的实测结果。
   - 必需：入站与出站报文标识符分表（修复上文问题一，同时删除原型中的 QoS1 钩子规避）；
   - 必需：`NextImmediate` 写出暂存报文后不从 inflight 删除，只清除暂存标记（修复上文问题二，设备的确认照常产生回执、归还配额；可参考上游 PR #564）；connector 仍保留按 Receive Maximum 的预检，不依赖暂存；
   - 必需：拒绝发布时的日志级别（见第 2 条）；
   - 必需：`packets` 解码器的 fuzz 测试（协议解析类代码，AGENTS.md §7）；
   - P2 fork 时评估是否列为必需补丁：#565 的 `DecodeLength` 等 3.1.1 帧校验问题与 #575 的 Keep Alive 溢出（两者都可由公网报文触发）、#568 / #573 的 QoS0 被 0x93 拒绝（与 A2 直接相关）；
   - 建议：显式的延迟确认接口（替代 `ErrRejectPacket` + 手写 PUBACK 的约定用法），可参考上游未合并的 PR #553（`OnPublishedSettle`）；
   - 建议：`$SYS` 发布可关闭（v2.7.9 只能把间隔设为极大值，启动时仍发布一次）。
   - **维护**：fork 的负责人按 CODEOWNERS 确定（`third_party/` 归仓库所有者）。按 DEP-43 的每月节奏人工比对上游 `main` 与 `release/2.8.0` 的 diff、上游安全公告与涉及 v2.7.9 的新 issue（fork 以本地目录 `replace` 引用，Dependabot 与 `go list -m -u` 都看不到上游变化），分诊结论记入 `third_party/mochi-mqtt/README.md`；上游的安全修复按 SEC-91 的时限移植到 fork。上游 `release/2.8.0` 若正式发布，评估改为跟随上游并只保留仍需要的补丁。
7. **互通与压测**：P2 用 paho 3.1.1 / 5.0 与至少一个嵌入式客户端（如 Paho Embedded C）补测报文标识符冲突与延迟确认；在三副本 JetStream 上复测基准矩阵（`make spike-mqtt` 的基准部分可直接复用），并加入「节点在途数达到节点级上限」的场景，观察背压下的吞吐与延迟。

### 影响

**正面**

- ADR-0008 的提交点经实测成立，且有不牺牲语义的高吞吐实现（批量异步）；百万在线的典型负载下 sync 也足够。
- 故障注入证明零丢失，并分别实测了 `Nats-Msg-Id` 吸收节点重试、processor 去重设备重发的分工。
- 跨节点会话接管在并发竞态下收敛到唯一的最新 epoch，接管时延约 2.5 ms；踢线丢失有对账兜底。
- 注册表故障有明确规则：上线 fail-closed，对账在条目缺失或 epoch 小于本连接时按 epoch 计数器自愈而不成批断开；epoch 在 Valkey 数据丢失后仍单调，满足 device 按 epoch 合并状态事件的前提。
- 提前暴露了 mochi 的报文标识符缺陷、发送配额暂存缺陷与本地接管语义冲突，P2 不会在生产中踩到。

**负面**

- 需要维护 mochi fork：每月人工比对上游并分诊，安全修复按 SEC-91 时限移植，fork 自带的测试与 fuzz 测试由 `make test-third-party` 运行。缓解：补丁最小化、逐个写改动记录与测试并向上游提 PR；上游正式发布包含两项修复的版本后评估退出 fork。
- 批量异步绕过了 mochi 的入站配额，在途上限（单连接与节点级）、背压与确认顺序都由适配层负责。缓解：原型已实现并测试；P2 的单元测试与压测覆盖。
- Valkey 不可用期间所有新上线被拒（已有连接不受影响），可用性依赖 Valkey Cluster 的秒级主从切换。
- epoch 的时间下限在主从时钟偏差之内的快速重连上仍有残余风险（见落地约定 4），依赖 NTP 与过期状态事件告警。
- 每次上线多一次注册表复核读取，接管时多一次 NATS 请求-应答。缓解：实测含接管的上线 p99 为 3.3 ms，远小于认证与 TLS 握手的耗时。

### 确认方式

- `make spike-mqtt`：在 testcontainers（`nats:2.15.2`、`valkey/valkey:8.1.11`）上以 `-race` 运行全部验证用例，再以非 `-race` 运行基准矩阵，输出本文的全部表格（基于上游 v2.7.9；fork 之后断言缺陷的用例按落地约定 6 改为断言修复后的行为）。
- `make test`：同目录的单元测试（进程内 NATS + miniredis）覆盖提交方式、失败策略、PubAck 丢失去重、接管与竞态、被取代连接的隔离、对账、下行回执、发送配额耗尽与报文标识符冲突。
- P2 connector 的注册表故障用例：
  - 主从切换丢失最近的写入（以删除或回退会话条目与 epoch 计数器模拟）后，在线连接不被断开并在一个对账周期内重新登记；
  - FLUSHALL 后连接不被成批断开，并在一个对账周期内重新登记；
  - FLUSHALL 或主从切换后设备重新上线，新 epoch 大于清空前的 epoch，状态事件不被判为过期（device D-N-1）；
  - 踢线指令丢失、新连接随后断开后，旧连接仍在一个对账周期内被断开，不会被重新登记；
  - Valkey 不可用期间 CONNECT 收到 0x88（3.1.1 为 0x03），恢复后能上线；
  - 对账触发的断开受按节点的分批限速约束。
- P2 验收：connector-mqtt 在 fork 后的 mochi 上通过同等用例，并在三副本 JetStream 上达到设计文档 §10 的 P2 指标。三副本部分在本机另起一个三节点 NATS 集群（UPLINK 流为 R3）复测基准矩阵与本机指标；日常开发用的 compose 按 MQ-07 保持单副本。

### 复审条件

- mochi 上游发布包含报文标识符分表与暂存报文修复的正式版本，或项目重新活跃（可评估放弃 fork）。
- 三副本压测表明批量异步或同步提交无法满足 P2 指标。
- 出现许可证友好、维护活跃、可嵌入且支持延迟确认的替代引擎。

## 各方案优缺点

### A1 同步提交

- 优点：实现最简单，完全在 mochi 的正常流程内（返回 `CodeSuccessIgnore` 后由 mochi 回 PUBACK）；QoS2 可以直接复用。
- 缺点：单连接吞吐约为 `1 / PubAck 往返`（单副本约 2000 条/秒，三副本推算 200～500 条/秒），高频网关受限。

### A2 批量异步提交（QoS1 选中）

- 优点：提交语义与 A1 相同；单连接吞吐提高约 11 倍，延迟与不等待相当。
- 缺点：依赖 `ErrRejectPacket` 不回确认的行为，PUBACK 由适配层写出；需要自行实现在途上限、背压与顺序（原型约 100 行）；不适用于 QoS2（PUBREC / PUBREL 状态在 mochi 内）。

### A3 不等待

- 优点：吞吐最高。
- 缺点：PUBACK 不代表已持久化，违背 ADR-0008；异步发布的在途上限满时直接失败丢消息（实测存储停顿时丢失 924 条已确认报文）。
- 否决理由：不满足零丢失。

### B1 否定确认（选中）

- 优点：设备明确感知失败，按 SDK 规则在应用层重发；实测零丢失；在途窗口不被占用。
- 缺点：3.1.1 只能用断开表达失败，故障期间有重连流量（协议规范 11.6 节计入连接频率限制）。

### B2 不回 PUBACK

- 优点：无需额外原因码。
- 缺点：clean start 下协议层不会重发（实测）；在途窗口被占满后设备上报停住，而心跳仍让连接存活。
- 否决理由：不能保证零丢失。

### C1 直接使用 v2.7.9

- 优点：零维护。
- 缺点：QoS2 入站报文标识符冲突无法用钩子规避；QoS1 规避依赖 mochi 内部处理顺序，升级即可能失效。
- 否决理由：存在无法规避的正确性问题。

### C2 fork 到 `third_party/`（选中）

- 优点：补丁可控、可审查，与 ADR-0007 落地约定第 2 条一致。
- 缺点：需要每月人工跟踪上游，自行移植安全修复。

### C3 跟随 `release/2.8.0`

- 优点：包含社区近一年的修复（88 个提交，2026-01～2026-09）。
- 缺点：未发布、无版本号；分支自身注释承认报文标识符冲突只修了 QoS1，问题二的修复 #564 也没有合入；改动面大，审查成本高。
- 否决理由：稳定性与审查成本；作为 fork 的参考来源。

## 相关链接

- 设计文档：[总体设计](../architecture/platform-design.md) §5.4、§5.6、§5.7、§5.8、§10；[device 设计](../design/device.md) 状态合并规则与 D-N-1
- 协议规范：[设备接入协议规范 v1](../protocol/device-protocol-v1.md) 2.10、3.4、4.8、4.9、11.5、11.7、11.8、14.4 节
- 规范：[NATS 消息规范](../standards/messaging-nats.md)（MQ-02、MQ-07、MQ-26～MQ-28、MQ-33、MQ-54、MQ-55、MQ-71）、[依赖管理规范](../standards/dependency-management.md)（DEP-43、DEP-50、DEP-51）、[安全编码规范](../standards/security.md)（SEC-91）、[测试规范](../standards/testing.md)（TEST-47）
- 相关 ADR：[ADR-0007 基于 mochi-mqtt 自研 MQTT 接入网关](0007-mqtt-gateway-on-mochi-mqtt.md)（本 ADR 部分取代其落地约定第 3 条的 epoch 生成方式）、[ADR-0008 存储提交点与幂等](0008-storage-commit-points-and-idempotency.md)、[ADR-0004 NATS JetStream 作为事件总线](0004-nats-jetstream-event-bus.md)、[ADR-0017 选用 Valkey 替代 Redis](0017-valkey-instead-of-redis.md)
- 改动记录：[0017 技术验证①](../0017-spike-mochi-jetstream-puback.md)、[0004 项目交接](../0004-project-handoff.md) §3.5.1、[0099 P2 前置 ADR 评审与接受](../0099-p2-adr-acceptance.md)
- 代码：`test/spike/mqtt/`、`Makefile` 目标 `spike-mqtt`
- 外部资料：MQTT 3.1.1（OASIS）2.3.1、4.4、4.6 节；MQTT 5.0（OASIS）2.2.1、4.4、4.9 节；[mochi-mqtt/server](https://github.com/mochi-mqtt/server)（v2.7.9、`release/2.8.0`、PR #553、#564、#573，issue #562、#565、#568、#569、#575）；[eclipse-paho/paho.golang](https://github.com/eclipse-paho/paho.golang)；[eclipse-paho/paho.mqtt.golang](https://github.com/eclipse-paho/paho.mqtt.golang)
