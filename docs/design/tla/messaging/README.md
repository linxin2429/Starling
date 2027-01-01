# 事务消息、重投与死信

依据 [消息规范](../../../standards/messaging-nats.md) MQ-34、35、38～42、49、50、58 和 [P3 契约 §7.2](../../p3-contracts.md#72-幂等和确认)。从仓库根目录执行 `make tla SPEC=messaging` 可检查全部 23 个配置。单条轨迹的取法见[验证索引](../README.md)。

## TLA+ 模型

| 模型 | 默认配置的参与者与性质 | 不同状态数 |
|---|---|---:|
| [OutboxRelay](OutboxRelay.tla) | 两任 leader，单条业务事务已经提交的 outbox。发布标记须有 JetStream 持久收件 `MarkedAfterStore`，新批次先通过租约检查 `BatchStartsWithLease` | 44 |
| [PublishHandover](PublishHandover.tla) | 两任执行者、旧任期的一次授权。执行权转交后旧批不得发出或落流 `Exclusive`。冻结后没有旧批或已取得终局证据时最终转交 `Progress` | 46 |
| [InboxCommit](InboxCommit.tla) | 一个 durable、两个 mid、两个消费者副本。一次本地副作用 `EffectOnce`，确认之前有已提交记录 `AckAfterCommit` | 425 |
| [DeadLetter](DeadLetter.tla) | 一个启用 DLQ 的消费者、一条消息、处理次数上限为 2，处理、转存和确认的任一步都可能中断。终止前已处理成功或写入死信 `TermAfterStore`，没有结果的消息始终可再次投递 `NeverStranded`，handler 调用不超过上限 `BoundedRuns`。[死信流恢复后](DeadLetter.recovered.cfg)最终有结果 `Resolved`，27 个状态 | 54 |

发布者的行锁与标记事务按 [store.claim](../../../../pkg/mq/outbox/store.go) 拆开。崩溃可能发生在锁定后、收到 PubAck 后、提交前后。未收到 PubAck 时允许消息已持久化或未到达。省略批内顺序、优先队列、清理、隔离与手工重排，不假定每次发布最终都会成功。

消费者按 [MarkTx](../../../../pkg/mq/inbox/inbox.go) 的唯一键竞争，把业务行、接管记录和本地副作用视为同一原子提交。事务回滚与提交后丢响应均允许重投。清理 inbox 后，`expired` 表示能独立复核的历史业务事实，只有能这样复核的路径才适用。永久证据缺失时应停止自动副作用，模型未模拟人工裁定。PG 之外的确认另见[投递](../rule/README.md)和[通知](../alarm/README.md)，[ADR-0041](../../../adr/0041-state-conditional-update-idempotency.md) 的条件更新参见[指令](../command/README.md)。

死信模型的安全性质不依赖公平性，默认配置允许原消息随时超过保留期。只有检查 `Resolved` 时假设死信流反复可用，写入与确认各自总会成功一次，不限制失败和退出的次数，也不考虑保留期。不含显式禁用 DLQ、暂停拉取、在途名额占满、人工恢复和 DLQ 的去重窗口，同一消息重复写入死信视为一条。

## 现行机制的边界

### M1 租约检查与发布之间可以换主

[有序交接](OutboxRelay.coordinated.cfg) 将换主时刻限制在旧批退出之后。两任都可认领并发布，18 个状态通过 `PublishWithLease`。租约到期接管时未承诺这个前提。

[OutboxRelay.takeover.violation.cfg](OutboxRelay.takeover.violation.cfg) 取与默认配置相同的两个开关，检查「发送瞬间只有租约持有者发布」。批前核验不能保证这一点，MQ-39 也不作此承诺（[ADR-0082](../../../adr/0082-outbox-handover-overlap.md)）。保留反例用来说明核验不等于独占。TLC 在第 5 个状态违反 `PublishWithLease`，退出 12。

1. A 的 [FencingToken](../../../../pkg/leader/leader.go) 成功读到自己的 revision。`Relay.step` 在每批开始时检查一次。
2. A 在进入 [claim](../../../../pkg/mq/outbox/store.go) 前暂停。租约到期，B 接手，A 还没处理取消信号，或取消尚未到达。
3. B 尚未锁到该行。A 先拿到 PG 行锁，[Relay.publish](../../../../pkg/mq/outbox/relay.go) 向 NATS 发出该 mid。消息接收端不检查 KV revision。

[真实 PG 与 JetStream 测试](../../../../pkg/mq/outbox/outbox_integration_test.go)暂停旧主续约时钟并阻塞已核验批次。KV 自然过期，新主接任后放行旧批。旧主可以发布并标记，下一批被拒。让消费者 Nak 后重投，inbox 只接管一次。这两个结果分别核对，单行锁与业务幂等不能证明发送时独占。

[PublishHandover](PublishHandover.tla) 对应已否决的 [ADR-0077](../../../adr/0077-outbox-publication-handover.md)，保留作为否决依据。它单独定义持久执行权，允许 KV 更替后、冻结生效前又签出旧许可。发出、超时、退出、到达和取得证据分别推进。只有持续可执行的冻结、结清和转交动作要求弱公平。失联进程、已送出请求没有终局证据时可永久阻塞。只验证一次交接，未验证多次选举、实际存储能否提供证据、复制丢写、客户端后台重试和跨流并发。现行 KV 持有者的 `PublishWithLease` 反例保留。

### M2 死信写入之前服务端不放弃消息

[ADR-0084](../../../adr/0084-client-side-delivery-limit.md) 取消了服务端的投递上限，由[客户端](../../../../pkg/mq/consumer.go)按投递次数判断用尽。以下反例说明为什么需要这样做，以及混跑期间的限制。

1. **服务端限制次数时，消息可能没有任何结果。** 最后一次投递写死信失败，唯一一次 MAX_DELIVERIES 通告没有收到，或补转也失败。服务端不再投递，[NeverStranded](DeadLetter.advisory.violation.cfg) 不成立。死信流随后恢复也无法补救，[Resolved](DeadLetter.limited.violation.cfg) 同样不成立。
2. **次数用完后不能再调用 handler。** 取消服务端上限后，如果仍把消息交给 handler，使进程退出的消息会无限重试，违反 [BoundedRuns](DeadLetter.spent.violation.cfg)。
3. **新旧版本混跑时没有这项保证。** 旧副本启动时把上限写回服务端，[NeverStranded](DeadLetter.mixed.violation.cfg) 不成立。新版副本每 15 秒核对一次并重新取消，预建的 durable 由 `iotctl nats init` 取消。已经被服务端放弃的消息不会因取消上限而恢复投递。

[真实依赖测试](../../../../pkg/mq/settle_integration_test.go)让 DLQ 拒收后恢复，核对死信补写且 handler 不再调用，并覆盖最后一次处理时进程退出和原地取消上限。剩余的丢失途径是原消息在死信写入前超过流的保留期，持续写入失败时[告警](../../../ops/runbooks/mq/iot-mq-dlq-unconfirmed.md)。

## 去掉保护的回归场景

| 配置后缀 | 触发步骤与正常结果 |
|---|---|
| OutboxRelay.early、noCheck | 取锁后未发就标记，或 A 在换主后新开批次。应保留待发布行、拒绝旧租约 |
| PublishHandover.takeover、timeout、exit、mixed、lateOpen、stuck | 绕过待结许可转交、超时或退出即结清、旧程序绕过许可都会让旧批晚发或晚到。冻结后仍能领取旧许可或取得终局后不结清会永久阻塞 |
| InboxCommit.early | 取件后立即退出，事务未提交时不能确认 |
| InboxCommit.parallel、replay | 两副本同时收到同一 mid，或首投成功、清理 inbox 再重放。分别依靠事务唯一键及独立业务事实只接管一次 |
| DeadLetter.order | 写死信前提前 Term，此后进程退出会丢失消息。应先取得写入确认 |
