# 放流、派发和阶段验收

从仓库根目录运行 `make tla SPEC=operations`。下列模型把跨服务的前置条件和状态转换分开验证。单条轨迹的取法见[验证索引](../README.md)。

## TLA+ 模型

| 验证对象 | 模型与规模 | 检查结果 |
|---|---|---|
| [JetStream §2](../../jetstream.md)、[P3 契约 §6、§11](../../p3-contracts.md)、[P3 运行 §6.2～6.3](../../p3-operations.md) | [InterestCutover](InterestCutover.tla)，一条 RAW、一个分区，原地扩过滤器的 writer 和新增 rule 各一个 | 默认 9 个状态，放流时两项变更均已完成 `AllReadersReady`，处理完成前有记录可读 `NoSilentLoss`。滚动场景加入丢失一个 durable，29 个状态，单独检查前者 |
| [P3 运行 §4](../../p3-operations.md)、[转发 §5.1](../../rule-sink.md) | [PermitWindow](PermitWindow.tla)，单个意图、两代工作租约、一次业务写出 | 70 个状态。签发限当前持有者 `CurrentHolderOnly`，开始写出时许可未到期 `StartsBeforeExpiry` |
| [P4 契约 §6.3](../../p4-contracts.md)、[Jobs §5.8、§6.4](../../p4-jobs.md)、[P4 验收 §6](../../p4-acceptance.md) | [FailureRate](FailureRate.tla)，两分片、两轮、阈值 50%、最低两个样本。普通场景两台设备各可重试一次，小阶段一台不重试 | 普通场景 3460 个状态，小阶段 58 个。按本轮每台最后结果重算 `CountsExact`，暂停快照一致 `SnapshotMatches`，判定循环持续可用时越线后最终暂停或条件消失 `TripWhenDue` |
| [P3 验收 §4](../../p3-acceptance.md)、[P4 验收 §2.4](../../p4-acceptance.md) | [Acceptance](Acceptance.tla)，两个候选版本、负载和恢复两项代表性检查，各轮可重复执行 | 1308 个状态。候选的通过证据不跨版本混用 `SameCandidate`，已证实的业务失败不能归入采样无效 `FailureVisible` |
| [P4 验收 §2.4](../../p4-acceptance.md) | [RunEvidence](RunEvidence.tla)，一项检查、首次失败或无效、修复后再跑一次 | 10 个状态。重跑不覆盖首次记录，报告能追溯两轮及其关系 `EvidenceRetained` |

### 放流后丢失消费者

[InterestCutover.disappeared.violation.cfg](InterestCutover.disappeared.violation.cfg) 在与 [rolling](InterestCutover.rolling.cfg) 相同的设置下检查 `NoSilentLoss`。单线程 TLC 在第 7 个状态退出 12。

1. 完成 writer 过滤器变更和 rule 注册，通过放流检查。
2. 发布一条 RAW，取得 PubAck，两个匹配者均未确认。
3. writer 的 durable 丢失，rule 确认。此时两个兴趣都已消失，writer 没有处理该条。没有要求 writer 已经观察到故障。

这是 P3 契约 §6.2 已明示的损失边界。删除 durable 与仅重启 Pod 必须区分。应复核发布冻结、连续位置缺口与人工核损记录，不能依据新建消费者成功宣称此前一条已恢复。这个模型只表示兴趣保留的保证终止，实际物理回收可能滞后。未模拟 MaxAge、容量或跨分区恢复。首次发布前无匹配者的去保护配置另对应 §11 的实测。窗口内原 ID 重发只返回原序号，在模型中是停顿步。

[真实 JetStream 对照](../../../../pkg/mq/jetstream_integration_test.go)分别停止实例和移除 durable，验证重建后窗口内同 MID 可得到重复确认却无法恢复原消息。按[冻结与核损手册](../../../ops/runbooks/mq/iot-mq-pipeline-durable-missing.md)核对来源代、连续位置及业务证据。

### 进展和未覆盖部分

- 许可从强复核开始计算，最早到期的任一限制抽象为 `Expire`。工作租约被回收后旧签发事务可以最后才返回，转入 `SENDING` 后仍可在实际写出前到期。未展开时钟误差、传输分段、结果不明后的处理和权限计算。授权续租见 [GrantReview](../ingest/GrantReview.tla)，外部效果见 [SinkDelivery](../rule/SinkDelivery.tla)。
- 熔断只对持续可执行的判定事务要求弱公平，须能取得锁且提交。永久数据库故障、从未得到调度和三秒时延不在保证内。已开始的结果事务可在恢复后才写入旧轮次，两个分片允许分别出现负增量。每次取设备行旧值、更新该行与分片合成一次原子提交。只有判定时刻的持续越线才要求动作，手动暂停或条件回落可解除义务。没有把阶段内设备早已全部放开的情形算成小阶段。占用与取消见 [BatchJob](../ota/BatchJob.tla)，当前模型不验证 K1～K8 的完整规模或通知到达时刻。
- 验收按每轮的证据分类。`Close` 在采集与清理核对后执行，记录通过证据。`FailureVisible` 限于当前轮，历史轮次能否追回由 RunEvidence 单独检查。省略归档介质、时钟精度、实际指标、文档变更免重跑和各变更的局部重跑清单。该检查不能代替实际阶段验收。

### 去掉保护的反例与回归场景

| 模型和配置后缀 | 故障注入和正常预期 |
|---|---|
| InterestCutover.missing、noInterest | 读者尚未建齐就尝试开启入口并发布首条。须保持封流，缺少全部兴趣时即使取得 PubAck 也不能认为有保留 |
| PermitWindow.old、late | 第一代在复核后暂停，第二代接管，再交回第一代请求。或转入发送后在写出前过期。分别核对拒绝旧请求、没有新业务字节 |
| FailureRate.stale、retry | 让旧事务最后更新同一个已换轮的分片，或在不同分片重复结算同一设备的不同尝试。只计本轮，每台最多一个样本，快照与逐台重算一致 |
| FailureRate.idle、drain | 最后一批结束后不再提供候选，或小阶段一台全部失败。仍须判定并暂停。恢复后没有样本时不得再次触发 |
| Acceptance.mixed、priority | 仅旧候选通过其中一项时发布新报告，或同轮同时有采样缺口及确证失败。分别应拒绝报告通过、保留失败 |
| RunEvidence.overwrite、omit | 重跑复用运行号，或发布时仅引用最后一轮。报告应能用两个独立编号找到两次证据和重试关系 |
