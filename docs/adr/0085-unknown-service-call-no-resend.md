---
status: 已接受
date: 2027-01-01
decision-makers: 仓库所有者（2027-01-01 委托评审）+ 架构组
---

# ADR-0085 服务调用的写出结果未知后不再自动重发，不增加协议字段

## 背景与问题

平台写出一条指令后可能收不到接入节点的回执。这时无法判断设备是否已经收到，command 会以同一报文 `id` 再发，并假定设备能按 [ADR-0041](0041-state-conditional-update-idempotency.md) 约定 1 和协议 4.9 节在十分钟内去重。在假时钟下让回执一直丢失，现有实现对同一条重启服务在十分钟内写出 26 次。

这个假定不总是成立。[反例清单](../design/counterexample-backlog.md)第 06 条中，补发在截止前入队，到达时设备记录已过期。第 07 条中，记录因容量不足被淘汰。设备用内存存储时，重启也会丢失记录，而「重启」本身就是服务调用。透传脚本没有把 `id` 编入帧时，设备完全无法识别重复。

仓库所有者已同意一个方向：Alink 请求增加可选的 `bizId` 和 `expireAt`，平台对非幂等指令在结果未知时停止重试，SDK 提供持久化的业务去重，容量满时返回 429。本 ADR 逐项核对每项能力消除哪条反例，再确定采用哪些。

本 ADR 部分取代 ADR-0041 约定 1 第四点。服务调用触发的下行不再依赖设备去重，其余下行不变。

问题：怎样使平台的重发不再引起不可重复操作的重复执行，并对已有设备同样有效？

## 决策驱动因素

- 结论不能依赖设备的存储、时钟和固件版本。已出厂的设备、透传产品和非 Go 设备都要覆盖。
- 确定没有写出的指令仍要自动重试，离线排队和上线补发不受影响。
- 不增加没有独立作用的协议字段。字段一旦发布就要长期兼容。
- 与 P3 规则动作一致。规则动作在结果未知时已经停止重发（[ADR-0049](0049-p3-rule-execution.md)、[P3 接入设计](../design/p3-integration.md)第 6 节）。

## 备选方案

- A. 只由平台停止重发。服务调用的写出结果未知后不再下发，等待设备回证。
- B. 只增加 `expireAt`。平台照常补发，设备拒绝晚于截止时刻的报文。
- C. 只增强设备侧判重。平台照常补发，SDK 持久化记录，延长保留期，容量满时返回 429。
- D. 完整方向。A、B、C 之外再加 `bizId`。

## 决策结果

选择 A。它单独消除第 06、07 条和设备重启的反例，不需要设备配合。B、C 都有剩余反例。D 中除停止重发以外的能力，只对「调用方重新创建指令」有作用，而这个问题可以用已有的服务输入参数解决。

1. **适用范围按方法确定，不由调用方声明。** 服务调用，含透传产品的服务调用，结果未知后不再重发。属性设置和属性获取照常重发，重复执行的结果相同，较早的设置已由 `COMMAND_SUPERSEDED` 拦截。自定义下行保持接口已写明的至少一次。
2. **确定未写出的照常重试。** 没有会话、无响应者、未订阅、限流、写队列已满等回执仍按原退避重试。一次下发中遇到无响应者时，仍可重新查会话再发一次。回执超时、回执无效或进程在记录结果前退出，都属于结果未知。
3. **NATS 已断开时不发送。** 客户端在断线期间会缓存请求，调用返回超时后仍可能在重连时发出。发送前先检查连接，未连接按确定未写出处理。没有这一项，NATS 短时中断期间的服务调用会全部变成结果未知。
4. **等待回证，十分钟后终结。** 首次下发结果未知的指令保持 `STATE_CREATED`，补发时结果未知的保持 `STATE_QUEUED`，`delivery_unconfirmed` 都为 true。送达回执和业务应答照常推进状态。仍无回证时，有效期与距首次可能写出满十分钟先到者为准：有效期先到置 `EXPIRED`，满十分钟置 `FAILED`，原因为 `COMMAND_DELIVERY_UNKNOWN`。两者都保留 `delivery_unconfirmed`，与原来的终态和时限相同。
5. **迟到的应答补记。** 指令以任何终态结束后收到首次业务应答时，只补记应答内容，状态、原因和完成时间不变，供调用方核实。
6. **不增加 `bizId`、`expireAt`，不改变 SDK 默认去重，不以 429 代替淘汰。** 理由见下文。

### 每项能力消除的反例

模型为 [OperationDedup](../design/tla/command/OperationDedup.tla)，链接指向反例配置。

| 能力 | 单独使用时剩余的反例 | 与停止重发一起使用时 |
|---|---|---|
| 停止重发 | 仅有[调用方重新创建](../design/tla/command/OperationDedup.reissue.violation.cfg) | — |
| `expireAt` | [设备时钟落后](../design/tla/command/OperationDedup.expire-clock.violation.cfg)、[记录被淘汰](../design/tla/command/OperationDedup.expire-evict.violation.cfg)、[设备重启](../design/tla/command/OperationDedup.expire-restart.violation.cfg) | 没有可拦截的重复。不能防止重新创建的指令重复执行 |
| 持久化 | [保留期不足](../design/tla/command/OperationDedup.device-window.violation.cfg)、[容量淘汰](../design/tla/command/OperationDedup.device-evict.violation.cfg) | 同上，缺少业务标识时[仍会重复](../design/tla/command/OperationDedup.reissue-id.violation.cfg) |
| 延长保留期 | [没有持久化](../design/tla/command/OperationDedup.device-volatile.violation.cfg)、容量淘汰 | 同上 |
| 429 代替淘汰 | 没有持久化、保留期不足。另外[拒绝从未执行过的操作](../design/tla/command/OperationDedup.device-refuse.violation.cfg) | 同上 |
| `bizId` | 同一指令重发时 `id` 本来就不变，没有作用 | 与上面三项设备能力[齐备时](../design/tla/command/OperationDedup.keyed.cfg)，可以识别重新创建的指令。[缺少持久化](../design/tla/command/OperationDedup.reissue-volatile.violation.cfg)则无效 |

设备仍是旧版本时，除停止重发以外的能力[全部不起作用](../design/tla/command/OperationDedup.device-legacy.violation.cfg)。

### 调用方重新创建指令与掉电边界

平台保证一条服务调用至多写入设备连接一次，不保证调用方的一次业务意图只执行一次。调用方在 `TIMEOUT`、`EXPIRED` 或 `COMMAND_DELIVERY_UNKNOWN` 之后再次调用，会得到新的指令和新的 `id`。

- **调用方**：先用 `GetCommand` 查看迟到的回证，再核对设备的实际状态。首次请求没有得到响应时，沿用同一个 `Idempotency-Key` 或 `request_id`。
- **需要安全重试的服务**：由产品把业务序号或操作号定义为服务的输入参数，设备把它与业务效果一起持久化。[计量示例](../../sdk/device-go/business_sequence_test.go)给出完整做法，[BusinessSequence](../design/tla/access/BusinessSequence.tla) 检查了掉电和重投。这种做法不受报文格式限制，透传产品也能使用。
- **外部效果已经发生、设备尚未记录就掉电**：平台和 SDK 都无法判断。执行器须能按操作号识别重复，或能查询实际状态。两者都没有时，只能人工核实。

### 影响

**正面**

- 对全部存量设备生效，包括没有去重的固件和帧中没有 `id` 的透传产品。
- 不改变报文格式、北向字段、数据库和 SDK。与规则动作的处理一致。P4 Jobs 的服务类指令经过同一流程，原设计中的同 `id` 重发随之取消。任务的 `max_retries` 默认为 0，大于 0 时会创建新指令，表示创建者允许重新执行。
- 平台内的正确性不再依赖任何时钟。十分钟只决定何时给出结论。

**负面**

- 回执丢失而设备确实没有收到时，服务调用不再自动恢复，在有效期或十分钟先到时结束，由调用方决定是否重发。主要发生在接入节点突然退出、NATS 网络中断而连接尚未判定断开，以及 command 在写出前退出时。回执丢失但设备已收到的，仍由送达回执或应答得出结果。
- 依靠自动重发的幂等服务同样停止重发。调用方确认服务幂等后，可以自行再次调用。
- 首次下发结果未知的服务调用由 `STATE_QUEUED` 改为 `STATE_CREATED`，因此不能取消，也不占离线队列。
- 同步服务调用在回执超时后不再补发第二次，由应答或超时结束。

### 升级与回退

- 只需升级 command，不分先后。[全部 command 副本升级后](../design/tla/command/ServiceOnce.mixed.violation.cfg)才有保证，混跑期间旧副本仍会补发，与升级前相同。
- 回退后恢复原来的补发。没有迁移和数据需要处理。
- connector、设备和 SDK 的新旧版本可以任意组合。

### 确认方式

- [ServiceOnce](../design/tla/command/ServiceOnce.tla) 检查占用、崩溃、停顿、两次请求和混跑下的写出次数，6 条保护各有反例。
- command 单测把模型反例写成用例：回执超时、定时重试、上线补发、终结扫描和崩溃接管，断言写出次数为 1。另断言属性设置、自定义下行与确定未写出的服务调用仍会重试。
- 集成测试在真实 NATS 与 PostgreSQL 上丢弃回执，核对模拟设备的执行次数。

### 复审条件

- 有产品需要对服务调用自动重试，且能证明设备端可以持久判重。届时优先考虑由物模型声明服务可重复，沿用 P3 `rule_command_targets` 的证据要求。
- 多个产品各自实现业务操作号，需要 SDK 提供统一的存储与接口。届时再评估 `bizId`。
- 出现必须拒绝迟到执行、且设备时钟可信的需求。报文已有创建时间 `ts`，先评估由服务按它判断。

## 各方案优缺点

### A. 只由平台停止重发

- 优点：只改 command，对全部设备有效。平台已有 `unconfirmed_at`，在写出前与占用同事务提交，可以直接作为停止的依据。
- 缺点：见负面影响。调用方重新创建的指令不在保护范围内。

### B. 只增加 `expireAt`

- 优点：时钟准确、记录未丢失时，可以拦住第 06 条。MQTT 3.1.1 设备也能得到截止时刻。
- 缺点：设备普遍没有可信时钟，平台的校时接口尚未实现。时钟落后会放行迟到的报文，时钟超前会拒绝有效的指令。对淘汰和重启无效，旧设备忽略该字段。MQTT 5 已有不依赖设备时钟的 Message Expiry Interval。

### C. 只增强设备侧判重

- 优点：持久化、覆盖重发期限的保留期和不淘汰[三项齐备时](../design/tla/command/OperationDedup.device.cfg)成立，平台可以继续自动重试。
- 缺点：只对升级后的设备有效，透传产品还需要提供 `id`。报文到达时间没有上界，保留期只能取经验值。保留期越长，容量越容易用尽，返回 429 后设备会拒绝全部新操作，包括停机一类的安全操作。

### D. 完整方向

- 优点：在 A 的基础上，调用方可以用同一 `bizId` 安全地重新创建指令。
- 缺点：设备端三项能力缺一不可，旧设备得不到保护，调用方却无法从接口得知某台设备是否支持。需要改协议、北向接口、数据库、脚本约定、SDK 和各语言设备实现。服务输入参数已能表达业务操作号，由产品和设备共同约定，不存在设备忽略未知字段的问题。

## 相关链接

- 设计文档：[command](../design/command.md) 第 5.5、6.2、6.5 节、[数据面共享契约](../design/data-plane.md)第 5.5、12.2 节、[设备 SDK](../design/device-sdk.md) 第 6.4 节
- 协议：[设备协议](../protocol/device-protocol-v1.md) 4.9、4.10 节
- 模型说明：[指令与定时器验证附录](../design/tla/command/README.md#服务调用结果未知后不再重发)
- 改动记录：[0389](../0389-offline-command-dedup.md)
