# 事务消息、重投与死信

依据 [消息规范](../../../standards/messaging-nats.md) MQ-34、35、38～42、49、50、58 和 [P3 契约 §7.2](../../p3-contracts.md#72-幂等和确认)。从仓库根目录执行 `make tla SPEC=messaging` 可检查全部 14 个配置。单条轨迹的取法见[验证索引](../README.md)。

## TLA+ 模型

| 模型 | 默认配置的参与者与性质 | 不同状态数 |
|---|---|---:|
| [OutboxRelay](OutboxRelay.tla) | 两任 leader，单条业务事务已经提交的 outbox。发布标记须有 JetStream 持久收件 `MarkedAfterStore`，新批次先通过租约检查 `BatchStartsWithLease` | 44 |
| [InboxCommit](InboxCommit.tla) | 一个 durable、两个 mid、两个消费者副本。一次本地副作用 `EffectOnce`，确认之前有已提交记录 `AckAfterCommit` | 425 |
| [DeadLetter](DeadLetter.tla) | 一个启用 DLQ 的消费者、最后一次投递及一次通告。显式终止前已写死信 `TermAfterStore`，本次处理最终结束 `Settled`，结果可以是失败 | 12 |

发布者的行锁与标记事务按 [store.claim](../../../../pkg/mq/outbox/store.go) 拆开。崩溃可能发生在锁定后、收到 PubAck 后、提交前后。未收到 PubAck 时允许消息已持久化或未到达。省略批内顺序、优先队列、清理、隔离与手工重排，不假定每次发布最终都会成功。

消费者按 [MarkTx](../../../../pkg/mq/inbox/inbox.go) 的唯一键竞争，把业务行、接管记录和本地副作用视为同一原子提交。事务回滚与提交后丢响应均允许重投。清理 inbox 后，`expired` 表示能独立复核的历史业务事实，只有能这样复核的路径才适用。永久证据缺失时应停止自动副作用，模型未模拟人工裁定。PG 之外的确认另见[投递](../rule/README.md)和[通知](../alarm/README.md)，[ADR-0041](../../../adr/0041-state-conditional-update-idempotency.md) 的条件更新参见[指令](../command/README.md)。

死信模型中弱公平只要求本次处理、通告分发与限时补转有结果，包括丢失、崩溃和超时。正常终点允许停顿。没有对下一次网络请求成功或新订阅者上线作假设。不含显式禁用 DLQ、流到期、人工恢复、跨流去重和通告内容非法的情况。

## 现行机制的边界

### M1 租约检查与发布之间可以换主

[有序交接](OutboxRelay.coordinated.cfg) 将换主时刻限制在旧批退出之后。两任都可认领并发布，18 个状态通过 `PublishWithLease`。租约到期接管时未承诺这个前提。

[OutboxRelay.takeover.violation.cfg](OutboxRelay.takeover.violation.cfg) 取与默认配置相同的两个开关，检查 MQ-39 中「只有持有租约的实例发布」。以发送瞬间为准，现有批前核验尚不能满足该要求。TLC 在第 5 个状态违反 `PublishWithLease`，退出 12。

1. A 的 [FencingToken](../../../../pkg/leader/leader.go) 成功读到自己的 revision。`Relay.step` 在每批开始时检查一次。
2. A 在进入 [claim](../../../../pkg/mq/outbox/store.go) 前暂停。租约到期，B 接手，A 还没处理取消信号，或取消尚未到达。
3. B 尚未锁到该行。A 先拿到 PG 行锁，[Relay.publish](../../../../pkg/mq/outbox/relay.go) 向 NATS 发出该 mid。消息接收端不检查 KV revision。

这条路径需要旧进程尚能执行一次 I/O。按批次开始时核验的口径，校验仍然有效；若要求在实际发送时独占，批前核验不足以给出该保证。单行锁仍约束并发认领，不能据此推断出现两次业务副作用。实现复核可在检查返回后停住旧批次，控制租约更替、取消送达及两次取锁的顺序，分别观察旧发布与最终本地接管数。未对真实进程暂停和 KV 时序做故障注入。

### M2 最后一投和通告补转都失败

[补转通道可用](DeadLetter.backup.cfg) 保留最后一投失败，要求这一次通告能送达、能取回原消息并成功发布死信，8 个状态通过 `AlwaysArchived`。此假设仅用于对照。

[DeadLetter.advisory.violation.cfg](DeadLetter.advisory.violation.cfg) 保留所有保护，单独检查“最后一投失败后最终必有死信”这一强保证 `AlwaysArchived`。TLC 以 13 退出。单线程轨迹如下。

1. 最后一次投递失败，向 DLQ 写入没有生效，消费者执行 Nak。源 durable 的投递次数已耗尽。
2. 通告实际送达。按序号取回或补转时仍发生故障。[onAdvisory](../../../../pkg/mq/consumer.go) 在错误路径记录日志并返回。同一通告没有持久重试任务。
3. 本次处理已结束，允许永久停顿，DLQ 中仍没有这条记录。通告经 core 订阅，未被订阅者收到时同样缺少补转依据。

MQ-50 描述了补转机制，[规则服务](../../rule.md) 已说明通告只能覆盖部分故障。仅依靠 DLQ 计数会漏掉这种失败，不能从中推断源记录已删除。业务对账、日志告警、人工恢复可另行介入。复核时让最后一投和通告处理的 DLQ 发布分别失败，保留源流与 durable，恢复后比对源序号、投递次数、回调和死信，不能用提前删除源记录模拟。

## 去掉保护的回归场景

| 配置后缀 | 触发步骤与正常结果 |
|---|---|
| OutboxRelay.early、noCheck | 取锁后未发就标记，或 A 在换主后新开批次。应保留待发布行、拒绝旧租约 |
| InboxCommit.early | 取件后立即退出，事务未提交时不能确认 |
| InboxCommit.parallel、replay | 两副本同时收到同一 mid，或首投成功、清理 inbox 再重放。分别依靠事务唯一键及独立业务事实只接管一次 |
| DeadLetter.order、hang | 写死信前提前 Term，或补转已开始却没有限时退出。应先保存、在限时内给出处理结果 |
