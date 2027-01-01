# 0389 服务调用结果未知后不再自动重发

| 项目 | 内容 |
|---|---|
| 编号 | 0389 |
| 日期 | 2027-01-01 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [反例清单](design/counterexample-backlog.md)第 06、07 条、[ADR-0085](adr/0085-unknown-service-call-no-resend.md)、[command 设计](design/command.md)第 5.5、6.2、6.5 节、[0304](0304-counterexample-followup.md)、[0310](0310-counterexample-backlog.md) |

## 一、计划

### 1.1 背景与目标

平台在回执丢失后以同一 `id` 重发指令，依赖设备在十分钟内去重。补发可能在设备记录过期后才到达，也可能遇到记录被淘汰或设备重启，不可重复的操作因此重复执行。

目标是平台的重发不再引起服务调用重复执行，结论不依赖设备的固件版本、存储和时钟。确定没有写出的指令照常重试，离线排队与上线补发不变。

### 1.2 范围

- 做：服务调用的写出结果未知后停止重发，等待回证，十分钟后以 `COMMAND_DELIVERY_UNKNOWN` 终结。NATS 已断开时不发送。迟到的应答补记。同步模型、设计、协议说明、接口注释和 runbook。
- 不做：不增加 `bizId`、`expireAt`，不改 SDK 的去重存储与淘汰策略，不改北向请求字段、数据库和事件契约。理由见 ADR-0085。
- 确认情况：仓库所有者 2027-01-01 委托评审，方案已确认，包括上述不做的部分。

### 1.3 现状核实

| 来源 | 现有行为 | 依据 |
|---|---|---|
| 一次下发之内 | 回执超时或无响应者时，重新查会话后以同一 `id` 立即再发一次，同步与异步相同 | `services/command/internal/biz/dispatch.go` 的 `transmit`、`second`，`services/command/internal/data/downlink.go` 的 `Send` |
| 定时重试 | 结果未知的异步指令转为 QUEUED，按 5、10、20、40、60 秒重试，距首次可能写出满十分钟为止 | 同目录 `outcome.go` 的 `retryAt`、`release`，`dispatch.go` 的 `acquire` |
| 上线补发 | 新会话上线约 5 秒后，按顺序补发全部 QUEUED 指令，包括结果未知的 | 同目录 `queue.go` 的 `Online`、`resendPage`，`resend.go` 的 `sendOrdered` |
| 终结扫描 | 进程在写出后、记录前退出时，租约到期后以同一 `id` 再次下发 | 同目录 `finalize.go` 的 `SweepCreated` |
| 报文 `id` | 始终为指令 mid 或首次分配的数字 ID，重发时不变 | 同目录 `command.go` 的 `MessageID` |
| 接入节点 | 收到请求只写一次。截止时间只在处理入口检查，进入连接写队列即回 WRITTEN，之后的排队与传输不再检查 | `services/connector/internal/biz/downlink/delivery.go` 的 `Deliver`，`services/connector/internal/service/mqtt/engine/downlink.go` 的 `peer.Deliver` |
| broker 重传 | 没有。所有连接强制 clean start，断开时清除在途报文，也没有按时间重传 PUBLISH | 同目录 `connect.go` 的 `OnConnect`，`third_party/mochi-mqtt` 只在恢复会话时调用 `ResendInflightMessages` |
| NATS 客户端 | 断线期间缓存请求，调用返回超时之后仍会在重连时发出 | 临时用例：断线时 `Send` 返回回执超时，恢复连接约 1.9 秒后节点收到报文 |
| 设备记录过期 | 自首次收到起固定十分钟，不可配置 | `sdk/device-go/dedup/store.go` 的 `lifetime`、`expire` |
| 设备记录淘汰 | 超过 4096 条或 4 MiB 时淘汰最早的完成记录，文件模式相同 | 同文件 `evict` |
| 设备重启 | 默认内存存储全部丢失。文件模式只持久化服务调用和透传 | `sdk/device-go/client.go` 的 `New`，`sdk/device-go/internal/inbound/request.go` |
| 设备无法识别 | 透传帧没有提供 `id` 时每次都执行，自定义下行没有 `id` | 同文件 `prepareRaw`，协议 4.9 节 |

重复执行只来自前四行，即 command 自己的重发。用现有单测夹具在假时钟下模拟回执一直丢失，同一条重启服务在十分钟内写出 26 次。

P3 规则动作已在结果未知时停止重发（`decide`、`rule_write.go` 的 `settleRule`）。P4 Jobs 的现有设计与此不同：属性与服务类指令在十分钟内仍以同一 `id` 重发（[Jobs 设计](design/p4-jobs.md)第 5.5、5.6 节），需要随本次修改。

### 1.4 方案要点

```mermaid
flowchart TD
  S["占用：同一事务写入租约和 unconfirmed_at"] --> C{"NATS 已连接"}
  C -->|否| M["确定未写出"]
  C -->|是| D["发送并等待回执"]
  D -->|WRITTEN| W["SENT，等待应答"]
  D -->|无响应者| A["重新查会话，再发一次"]
  A --> D
  D -->|明确拒绝写出| M
  M --> R["清除标记，按原退避重试"]
  D -->|"超时、无效回执或进程退出"| U{"重复执行结果相同"}
  U -->|"是：属性设置、属性获取、自定义下行"| R2["保留标记，十分钟内重发"]
  U -->|"否：服务调用"| H["保留标记，不再占用"]
  H -->|"送达回执或应答"| E["按回证推进"]
  H -->|"满十分钟"| F["FAILED：COMMAND_DELIVERY_UNKNOWN"]
```

- 按 `Command.Method` 判断，透传产品的服务调用同样适用。自定义下行虽可能不幂等，但接口已写明至少一次，且没有业务应答可供核实，保持不变。
- `unconfirmed_at` 已在写出前与占用同事务提交，直接作为停止的依据，不增加列。
- 首次下发结果未知时不入队，保持 CREATED，由终结扫描在截止时处理。补发时结果未知的保持 QUEUED，`retry` 定时器的到期时间改为截止时刻。

### 1.5 影响面

| 维度 | 影响 |
|---|---|
| 服务 | command。connector、processor、scheduler 不变 |
| 共享库 | `pkg/downlink` 在发送前检查连接，新增一个表示确定未发送的错误。规则动作在 NATS 断开时由结果未知改为可以重试 |
| API / proto | 字段不变，修改注释。首次结果未知的异步服务调用返回 `STATE_CREATED`，原为 `STATE_QUEUED` |
| 设备协议 | 报文格式不变。4.9 节写明服务调用不再重发，附录 B 登记。设备按 `id` 去重的要求保留，用于属性设置、透传和旧版平台 |
| SDK | 代码不变，更新说明 |
| 数据库 / 迁移 | 无。修改两条平台扫描的条件 |
| 事件契约 | 无 |
| 配置 / 部署 | 无。全部 command 副本升级后才有保证 |

### 1.6 实施清单

设计确认后按以下顺序实施。

**代码**

| 文件 | 改动 |
|---|---|
| `services/command/internal/biz/command.go` | 增加按方法判断能否重发的函数。`Answer` 允许对因 `COMMAND_DELIVERY_UNKNOWN` 终结的指令补记首次应答 |
| `services/command/internal/biz/dispatch.go` | `transmit` 在服务调用结果未知时不发第二次。`decide` 不把它入队。`acquire` 在标记存在且未到截止时拒绝占用，到截止时终结 |
| `services/command/internal/biz/outcome.go` | 结果未知的服务调用，`retry` 意图的到期时间取截止时刻 |
| `services/command/internal/data/platform.go` | 重新投递扫描和触发点修复跳过未到截止的结果未知服务调用，避免反复领取和提前改变定时器版本 |
| `pkg/downlink/client.go`、`services/command/internal/data/downlink.go` | 未连接时不发布请求，映射为确定未写出 |
| `api/proto/iot/command/v1/command_service.proto`、`errors.proto` 及生成文件 | 更新重复下发、状态与 `COMMAND_DELIVERY_UNKNOWN` 的说明 |

**测试**

| 文件 | 用例 |
|---|---|
| `services/command/internal/biz/usecase_test.go`、`command_test.go`、`sync_test.go`、`resend_test.go` | `TestUnknownServiceRetryCrossesCutoff` 改为断言写出 1 次、截止时终结。回执超时后经定时重试、上线补发、终结扫描和崩溃接管都不再写出。属性设置、自定义下行仍重发。无响应者与未连接仍重试。送达回执和应答在等待期间推进状态，终结后补记应答 |
| `services/command/internal/data/repo_integration_test.go` | 两条平台扫描在截止前后的结果，核对执行计划 |
| `services/command/server/faults_integration_test.go` | 真实 NATS 下丢弃回执，模拟设备只收到一次。断开 NATS 后调用服务，恢复后执行一次 |
| `pkg/downlink/client_test.go` | 断线期间返回确定未发送，重连后节点收不到该请求 |
| `test/e2e/command_test.go` | 服务调用丢失回执后执行计数为 1，状态与 `cmd_log` 一致 |

**文档**（设计确认后再改正文）

| 文件 | 改动 |
|---|---|
| `docs/design/command.md` | 第 2 节 G2 分别写明服务调用、属性设置和自定义下行的保证，删除实现差距段。第 5.2、5.5、5.6、6.1、6.2、6.5、9.5、13 节更新重发条件、结果处理表、状态和 NATS 中断的处理。「TLA+ 模型」一节链接 `ServiceOnce`、`OperationDedup` |
| `docs/design/data-plane.md` | 第 5.5 节的补发规则与时序图、第 5.7 节的转移、第 7.3 节的 `expire_time`、第 12.2 节的下行重试、第 12.5 节的 NATS 中断、第 12.7 节的验收 |
| `docs/design/device-sdk.md` | 第 2 节 G3 的适用范围，第 6.4 节改写业务去重的适用条件、掉电边界与执行器要求 |
| `docs/protocol/device-protocol-v1.md` | 4.9 节的下行重发、11.5 节的补发说明，附录 B 登记。写明其他接入方式的回执须区分确定未写出与结果未知 |
| `docs/design/p4-jobs.md` | 第 5.5、5.6 节改为服务类指令不再重发。第 3.3 节写明 `max_retries` 大于 0 表示允许重新执行 |
| `docs/design/connector.md` | 第 6.11 节写明各回执是否确定未写出，第 10 节的去重说明 |
| `docs/design/counterexample-backlog.md`、`docs/design/tla/findings.md` | 第 06、07 条改为已修复，写明剩余边界 |
| `docs/ops/runbooks/command/iot-command-delivery-unknown.md` | 含义、按指令核实的步骤和重新调用的条件 |
| `docs/open-issues.md`、`CHANGELOG.md` | 删除已修复的条目，登记行为变化 |

### 1.7 风险与回滚

- 回执丢失且设备确实没有收到时，服务调用在有效期或十分钟先到时结束，不再自动恢复。发送前检查连接后，只剩请求已发出而节点退出、网络中断尚未被发现和 command 写出前退出三种情形。`IotCommandDeliveryUnknown` 的告警阈值不变，只统计满十分钟的。有效期不超过十分钟的以 EXPIRED 结束，不计入该告警，用 `iot_command_dispatch_total{result="unknown"}` 观察全部结果未知的下发。
- 滚动升级期间旧副本仍会补发，与升级前相同。回退代码即恢复原行为，没有数据需要处理。
- 保证依赖已提交的 PostgreSQL 事务不丢失。异步复制的从库提升后，可能丢失 `unconfirmed_at` 并再次下发，规则动作有同样的前提。

### 1.8 验证方式

1. 编码前用 `make tla SPEC=command` 检查设计。
2. 先用现有实现运行新用例，确认因写出次数大于 1 而失败，再修改实现。
3. 运行 command、`pkg/downlink` 的单测和 command 集成测试。
4. 修改涉及设备协议、公共接口说明和幂等语义，提交前由未参与实现的代理独立审查。
5. 合入前按累计差异执行全仓集成、全栈冒烟和 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/adr/0085-unknown-service-call-no-resend.md` | 决策、备选方案与每项能力对应的反例 |
| 新增 | `docs/design/tla/command/ServiceOnce*`、`OperationDedup*` | 平台侧停止重发，默认配置与 6 个反例。比较各项能力，4 个通过的配置与 11 个反例 |
| 修改 | `services/command/internal/biz/command.go`、`dispatch.go`、`outcome.go`、`build.go`、`rule.go`、`rule_write.go` | 服务调用结果未知后，本轮不再发第二次，不入队，不再占用。`retry` 只登记期满终结的时刻，旧版本登记的短间隔 `retry` 到达时改登记。任何终态之后的首次应答只补记内容 |
| 修改 | `services/command/internal/biz/rebuild.go` | 结果未知且满十分钟的排队指令，不论设备是否在线都补登记终结 |
| 修改 | `services/command/internal/data/platform.go` | 重新投递扫描和触发点修复跳过未期满的结果未知服务调用，队列核对多读 `method` 与 `unconfirmed_at` 两列 |
| 修改 | `pkg/downlink/client.go`、`services/command/internal/data/downlink.go` | 发送指令前检查 NATS 连接。未连接返回 `ErrNotConnected`，与无响应者同样按确定未写出处理 |
| 修改 | `api/proto/iot/command/v1/`、`api/proto/iot/event/v1/` 及生成文件、`docs/api/error-codes.md` | 只改注释：重复下发、状态、`reply_code` 与 `COMMAND_DELIVERY_UNKNOWN` |
| 修改 | `apps/simulator/internal/biz/verify/commands.go` | 下行对账要求非透传设备的同一条服务调用至多收到一次。因 `COMMAND_DELIVERY_UNKNOWN` 失败的指令不核对执行次数，不再只看会被迟到送达回执清除的未确认标记 |
| 修改 | command 的 biz、data、server 测试，`pkg/downlink/client_test.go`，模拟器对账测试 | 见 2.3 节 |
| 修改 | `docs/design/` 的 command、data-plane、device-sdk、connector、p4-jobs，`docs/protocol/device-protocol-v1.md`，`docs/standards/messaging-nats.md` | 各类指令能否重发、回执能否证明未写出、业务去重的适用条件与掉电边界、MQ-32 的条件 |
| 修改 | `docs/design/counterexample-backlog.md`、`docs/design/tla/findings.md`、`docs/design/tla/command/README.md`、`docs/adr/README.md` | 第 06、07 条改为已修复并写明剩余边界，登记模型与 ADR |
| 修改 | `docs/ops/runbooks/command/` 的 `iot-command-delivery-unknown.md` 与 `iot-command-retry-backlog.md`、`docs/ops/load-test.md` | 含义、定位故障时刻、逐条核实和重新调用的条件，登记积压对各类指令的影响。`p2-redelivery` 的重复样本来源 |
| 修改 | `docs/open-issues.md`、`CHANGELOG.md` | 删除已修复的条目，登记行为变化 |

### 2.2 与计划的偏差

- `retry` 定时器提前到达时不直接丢弃，否则唯一一次定时器被消费后，QUEUED 的指令要等到有效期才终结。提前不超过 10 秒的按剩余时间推迟，更早的改登记到期满时刻。
- 补记应答的范围由 `COMMAND_DELIVERY_UNKNOWN` 扩大到全部终态。设备可能在指令以 EXPIRED、CANCELED 或被取代结束之前已经执行，只对一种原因补记会丢掉同样有用的证据。规则动作从未写出时不接受应答，这一规则不变。
- 满十分钟的排队指令由队列的周期核对终结，不由终结扫描处理，并且包含属性设置与自定义下行。理由见 2.3 节第一轮独立审查。
- 没有在 `test/e2e/command_test.go` 增加丢失回执的用例。该用例只能访问对外端口，不能在 Compose 中只丢弃回执，又不影响其他用例。真实 NATS 上的丢弃回执与断线由 `services/command/server/faults_integration_test.go` 覆盖。全栈改由模拟器对账检查，冒烟和各故障场景都会执行，其中 `p2-redelivery` 会暂停接入节点。
- 连接检查只用于需要回执的指令下发。广播与系统应答不等待回执，没有重发，保持不变。
- 计划中的用例集中写在 `usecase_test.go`，执行计划写在 `lifecycle_integration_test.go`，没有修改 `resend_test.go`。
- Jobs 不限制 `max_retries`，只在设计中写明大于 0 表示允许重新执行。

### 2.3 验证结果

**先在旧实现上运行新用例。** 以下用例因预期原因失败，修复后通过。

| 用例 | 旧实现的结果 |
|---|---|
| `biz` `TestUnknownServiceSentOnce`：回执超时、透传产品、记录前崩溃、离线补发 | 4 个子用例都写出 2 次，预期 1 次 |
| `biz` `TestUnknownServiceConfirmed`、`TestDispatchFailureAfterTimeout/service_invoke` | 写出 2 次，预期 1 次 |
| `biz` `TestLateAnswer/unknown` | 应答码为 0，预期补记为 200 |
| `data` 集成 `TestRepository/awaiting` | 期满前仍被重新投递扫描选中 |
| `server` 集成 `TestStack/serviceAckLost` | 首次补发即收到 2 次，两个会话共 4 次，预期 1 次 |
| `server` 集成 `TestStack/serviceDisconnected` | NATS 恢复后节点收到 2 次，预期 1 次 |
| `pkg/downlink` `TestClientNotConnected` | 断线期间的请求在重连后先到达节点 |
| 模拟器 `TestDownlinkArchive` | 没有新检查时，服务调用收到 3 次仍判为通过 |
| 模拟器 `TestUnknownDeliveryReceipt` | 终结后只补记了送达回执的指令，被误判为执行次数不符 |

`TestUnknownRetryCrossesCutoff`（属性设置仍重发）、`TestUnwrittenServiceRetried`（确定未写出的服务调用仍重试）、`TestRuleUnsentTwice`（规则动作两次确定未发送后仍可重试，恢复后只写出一次）在新旧实现上都通过，用于保护不变的行为。

**修复后的检查**

- command、`pkg/downlink`、模拟器 `internal/biz` 的单测通过，带竞态检测。command 的 `server`、`internal/data` 两个包的集成测试全部通过，带竞态检测，用时 182 秒和 12 秒。
- `make tla SPEC=command` 退出码为 0，21 个正常配置通过，64 个反例命中。实现没有改变模型。
- `make generate` 之后 `make lint-breaking` 通过。

**执行计划。** 在 40 万行、其中 CREATED 与 QUEUED 各 2 万行且全部结果未知的数据上，用真实账号对比改动前后的语句。

| 语句 | 索引 | 改动前 | 改动后 |
|---|---|---|---|
| 重新投递扫描，500 行一页 | `idx_command_created_at_undispatched` 的分区索引 | 缓冲页 514，3.9 ms | 缓冲页 1006，4.0 ms |
| 触发点修复，单行更新 | `idx_command_open_device` 的分区索引 | 0.39 ms | 0.04 ms，不再更新该行 |

索引不变。扫描多读的是等待中的服务调用，只保留到首次可能写出后十分钟，此前它们每轮都会被领取并再次下发。

**第一轮独立审查。** 两项阻断、两项建议，全部修改。

| 发现 | 改法 |
|---|---|
| 阻断：旧副本登记的短间隔 `retry` 在升级后到期，逐条 NAK 近十分钟，占满 `command-timer` 的 500 条在途上限，阻塞全部租户 | 剩余超过 10 秒时，在同一事务递增 `attempts`、重新登记到期满时刻，然后确认消息。不超过 10 秒才推迟 |
| 阻断：有效期不超过十分钟的服务调用先置 EXPIRED，之后的应答被丢弃，与对外说明不符 | 已终结且没有应答的指令一律补记首次应答。说明中写明有效期与十分钟先到者为准 |
| 建议：补发写出后记录失败、设备随后离线时，满十分钟也不终结 | 周期核对不再要求这类指令的设备在线 |
| 建议：`COMMAND_STATE_CREATED`、重试积压 runbook、在途核算的说明没有同步 | 已同步 |

以下用例在修改前因预期原因失败，修改后通过。

| 用例 | 修改前的结果 |
|---|---|
| `biz` `TestEarlyServiceRetry` | 提前近十分钟的定时器返回推迟，预期确认并重新登记 |
| `server` 集成 `TestStack/serviceEarlyRetry` | 真实 JetStream 上，消息 8 秒内一直在途 |
| `biz` `TestServiceExpiresBeforeCutoff`、`TestLateAnswer` 的 expired、canceled、evicted、superseded | 应答码为 0，预期 200 |
| `biz` `TestRepairUnresolvedService` | 设备离线时，期满后核对仍不登记定时器 |
| `data` 集成 `TestRepository/awaiting` | 队列核对读不到 `method` 与 `unconfirmed_at` |

推迟的界限取下发租约的 10 秒。等待他人下发时最多也推迟这么久，在途核算只需一个上限。scheduler 副本的时钟偏差超过 1 秒就停止竞争分片并告警，期满时刻又固定不变，因此 scheduler 的偏差只会推迟，不会反复登记。command 主机的时钟慢 10 秒以上时会重复登记，次数有界。

`TestTransitions` 原来断言 FAILED、EXPIRED、CANCELED 不接受应答，按新规则改为补记。设计文档中没有必须排除某个终态的依据。

审查建议由终结扫描领取期满的 QUEUED 指令。在同样的 40 万行数据上，QUEUED 2 万行，其中 200 条结果未知，对比如下。

| 语句 | 使用的索引 | 缓冲页 | 耗时 |
|---|---|---|---|
| 终结扫描增加 QUEUED | `idx_command_open_deadline_at`，不能缩小范围 | 20,112 | 50 ms，读 40,001 行返回 200 行 |
| 队列核对，改动前，500 行一页 | `idx_command_open_device` | 1,132 | 0.60 ms |
| 队列核对，改动后，500 行一页 | 同上 | 1,132 | 0.49 ms |

没有现有索引能支撑前一种做法。它每 30 秒读完全部未终结的行，离线排队越多越慢。队列核对本来就逐行读取 QUEUED 指令，只多取两列，因此在这里处理，不加索引。代价是最多晚一个核对周期（10 分钟）。

没有定时器的属性设置和自定义下行有同样的缺口，用同一条件一并处理。设备在有效期内一直没有上线时，它们的终态由 EXPIRED 变为 FAILED（`COMMAND_DELIVERY_UNKNOWN`），与共享契约第 5.5 节「满 10 分钟仍没有回证置 FAILED」的规定一致。

**第二轮独立审查。** 通过，没有阻断问题。审查者用真实 JetStream 投入 1,200 条早到的定时器和 400 条重复投递，0.85 秒内全部确认，其他设备的 `resend` 正常处理。两条建议已采纳：

- 从未写出的规则指令不接受应答，这条规则只剩 `feedback` 一处判断，此前没有用例。增加 `biz` `TestUnwrittenRuleAnswer`，去掉该判断时失败，恢复后通过。
- 设计中「时钟偏差不会引起重新登记」改为区分 scheduler 与 command 主机。

- TLA+ 范围（command）：只新增 `ServiceOnce`、`OperationDedup` 及其配置，原有模型、配置和性质没有改动。README 更新了说明和活性假设对应的代码。
- TLA+ 独立审查（command）：通过，未参与实现的审查代理复跑全部配置，核对 17 个新增反例都因各自声明的性质失败，另做报文晚到与丢失的变体检查 259 个状态，全部性质成立，新旧混跑仍有反例。`WF_vars(Settle)` 的假设在实现中有对应：CREATED 由终结扫描处理，QUEUED 由 `retry` 定时器处理，缺失时由周期核对补登记。
- TLA+ 版本（command）：be2988c63464d775fa7d807c4b3e4d9d3570f5bedb54b2ec71f2bfb5777db022

**影响面核对**

| 位置 | 结论 |
|---|---|
| 模拟器下行对账 | 结果未知的指令不核对次数，终结后只补记送达回执时同样如此。补记应答后要求执行一次，EXPIRED 与 CANCELED 的指令补记后也按此判断。另增加服务调用至多收到一次的检查 |
| `p2-redelivery` | 重复样本只来自属性设置（占指令的 60%）。估算由约 50 条降到约 30 条，仍高于门槛 10 条，尚未实测 |
| `p2-connector-kill`、`tdengine-outage`、冒烟、`test/load/command` | 不依赖服务调用重发。节点终止后，结果未知的指令在对账前已满十分钟 |
| `test/e2e` | 没有用例依赖重发 |
| 规则触发 | `COMMAND_DELIVERY_UNKNOWN` 不触发规则，只认首次终态，补记不触发 |
| alarm、notify、push、data | 没有依赖重发的逻辑 |
| 告警 `IotCommandDeliveryUnknown` | 阈值不变，含义与处置已更新 |
| P4 Jobs、OTA | 下发尚未实现，Jobs 设计已更新。升级通知不属于服务调用，不变 |

### 2.4 遗留问题与后续事项

- 仓库所有者 2027-01-01 委托评审，ADR-0085 在独立审查通过后接受。
- 全仓集成、全栈冒烟和 `make ci` 与同批改动一起在最后一轮执行，结果写入最后一份记录。下次运行 `p2-redelivery` 时核对重复样本数。
- 新旧 command 副本混跑只有推演、模型和模拟旧定时器的用例，没有在完整集群上演练。
- 调用方重新创建的指令，以及外部效果发生后、设备记录前掉电，不在平台保证之内，边界见[设备 SDK 设计](design/device-sdk.md)第 6.4 节。
