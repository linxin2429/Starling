# 告警与通知协议验证

对应 [alarm 设计](../../alarm.md)、[notify 设计](../../notify.md)和 [ADR-0050](../../../adr/0050-p3-signals-and-delivery.md)。按业务提交点拆分检查。[配额回落](#配额告警的解除条件)保留一种错误解释的反例，其余反例均需人为撤掉保护才出现。

## TLA+ 模型

在仓库根目录执行 `make tla SPEC=alarm`。下表为默认配置实际探索的不同状态数。每个模块注释列出代码位置。每条业务性质有单独配置验证反例，`OriginalScope` 有两个不同的反例。

| 模型与设计章节 | 规模与交错 | 业务性质 | 状态数 |
|---|---|---|---:|
| [SignalFence](SignalFence.tla) · alarm §6.1、6.2、7.2 | 1 个兼容键、前后 2 版、开警→解除→再开警 3 个动作。旧版尾号取 1 或 2，切换回包与重投顺序可变 | `OrderedEffects` 只提交连续前缀，开单、清除与活动标志相符。`OldPrefixDrains` 处理持续可用时，已落库的旧前缀最终处理完毕或被停用中断 | 318 |
| [IncidentTimer](IncidentTimer.tla) · alarm §6.3、6.5、7.1、7.3 | 同键 2 轮持续异常，各 2 级升级。消息消费和锁外取证的补偿请求争用同一提交点 | `LatchedUntilExit` 手工清除后等待真实退出。`EscalateOnce` 只允许原实例仍在触发时按当前代生效一次。`HighestDueOnly` 两级同时逾期时只发最高级候选，低级记合并 | 1771 |
| [StormBucket](StormBucket.tla) · alarm §6.4～6.6、7.3 | 2 条升级候选，1 条受静默控制，另 1 条受父告警控制。封桶、接手、撤销静默、崩溃和复查交错 | `ClosedMembership` 封桶后不追加。`CurrentEligibility` 以提交时的资格为准，成员不能重复发出或既发出又待复核 | 836 |
| [QuotaSignal](QuotaSignal.tla) · alarm §6.9、p4-quota §9.4 | 1 个有策略的配额范围，4 个窗口中 1 个缺测。重复、乱序投递 | `NoWindowRegression` 旧样本不倒退水位。`CompleteLowClears` 应用第 3 桶的完整回落值后不再活动 | 11 |
| [NotificationIntake](NotificationIntake.tla) · notify §6.2、6.9、7.2、7.5 | 1 个业务 ID、2 个 mid、1 个站内信目标。核实过程可中断，消费和入箱工作可重试 | `VerifiedIdentity` 已确认的接管有持久去向，只有原始意图占据业务键。`SingleInbox` 删除后重试不重新入箱 | 101 |
| [RecipientScope](RecipientScope.tla) · alarm §6.7、notify §6.2、6.3 | 2 位值班人、2 个原对象成员段、最多 2 次放行。首次明确拒绝才允许第二次 | `OriginalScope` 不改投下一班，原设备成员段中断后不能再用旧意图 | 96 |
| [FrozenDispatch](FrozenDispatch.tla) · notify §6.1、6.3、6.4、7.1、7.3 | 1 份配置、2 个地址修订、2 笔同址通知。覆盖停用、换址、免打扰结束、封口、重验、撤权和一次安全重试 | `OriginalContact` 原挑战不能核验新地址。`WholeGroupEligible` 发放许可时冻结集合须整体有效 | 1259 |
| [SendLease](SendLease.tla) · notify §6.5、6.8、7.2、13.1 | 2 个出口执行槽、最多 3 代租约、2 次自动尝试。获准未写出、已受理但报告丢失均可失联 | `OnePermitPerLease` 只有当前代取得一次许可和扣费记录。`NoDoubleAcceptance` 未取得明确未受理证明时不能导致再次受理 | 520 |
| [ReceiptReconcile](ReceiptReconcile.tla) · notify §6.8、7.4、17.2、alarm §6.7 | 2 个目标、8 个时刻。首目标已受理，第二个明确拒绝后可在 20 分钟后补偿。查询、到期、迟到和重投并发 | `NoLateEvidence` 旧尝试不借新上界。`NoResultRollback` 旧结果不覆盖更高修订。`Finalized` 观察期全部结束且处理持续可用时，待查数最终归零 | 8157 |
| [Announcement](Announcement.tla) · notify §6.9、7.5 | 1 份定向定时公告、2 位用户。复核、提交、成员变化、撤回、阅读及展示期结束交错 | `WithdrawalWins` 旧的激活结果不能覆盖撤回。`NoAudienceExpansion` 阅读限于冻结名单与现有成员的交集 | 200 |

[告警导出 §6.8、7.4](../../alarm.md) 和 [数据导出 §6.2](../../p3-data.md) 的共同步骤见 [ExportTask](../ingest/ExportTask.tla)。模型只适用于步骤提交、已冻结分片的重试、取消与完成竞争、终态释放一次配额。告警导出的分片 ID 清单、统计截止点和签发审计需另外验证。

### 模型边界

- `SignalFence` 和 `ReceiptReconcile` 允许处理副本和依赖任意失效或恢复。故障期间仍可发生远端切版、时钟推进或上游消费。只对已经具备执行条件的旧信号处理和观察期收尾加弱公平性。两条活性性质都以处理条件最终持续可用（`<>[]available`）为前提。持续中断或反复失效时不承诺完成，安全性仍须成立。没有假定会有新信号或供应商一定回复。
- 单事务提交视为原子动作，提交前回滚或未生效的超时对应停顿。进程退出丢失唤醒、锁外核验、许可持有者或查询中的临时状态。持久事实继续可读。模型没有模拟数据库丢失、灾备回退、限流、跨租户访问或不同二进制版本混用。
- 告警只选兼容且持续有权的信号交接路径，未覆盖分页身份、不兼容键的跳过证明、24 小时人工复核和全部模板阈值。定时器折叠了调度器内部状态，只取已核实的到期证据。降噪只含一个静默区间和一个确定的父状态，未验证千人拆组、未知父级超时和跨桶排序。
- 通知只检查一组可核实的来源和目标，不模拟同 mid 冲突的人工修复、时区投影、实际供应商、连接探测、审批人资格、全租户公告及费用计算。出口按同一许可最多写出一次。查询仅保留完整可信的终局回证，聚合检查待核验数、截止和版本，未展开争议证据、精确查询档位和所有计数组合。各模型分别检查，未作跨模块组合证明。

## 配额告警的解除条件

[alarm §6.9](../../alarm.md) 与 [rule-runtime §7.4](../../rule-runtime.md) 都按样本质量区分断档与其后的新证据。断档本身不能清除已有实例。完整新桶开启新的连续段。[p4-quota §2 的 QT-G7 及 §9.4、10.3](../../p4-quota.md)要求回落到 80% 后解除，缺测时不发送也不改变状态，回落时只再发一次。

对需要多个连续桶的模板，断档后重新累计与保持活动一致。配额模板只需一个完整的低值桶。如果把「窗口跳跃」解释为断档后首个完整低值桶也不能解除，最后一个解除机会会丢失。

| 顺序 | 固定限额 100，窗口长 5 分钟 | 结果 |
|---|---|---|
| 1 | 第 1 桶用量 90 | 发样本 1，开始持续观测 |
| 2 | 第 2 桶缺测 | 不发，保持观测 |
| 3 | 第 3 桶用量 80 | 发最后的样本 3，回到静默 |
| 4 | 依次消费样本 1、3 | 1 开警。若强制要求相邻，3 只推进水位，实例仍活动，违反 `CompleteLowClears` |
| 5 | 第 4 桶及以后仍为 80 或以下 | 没有新样本可用于解除。重复投递 1、3 也不能推进水位 |

默认配置遵循 [security 和 securityThreshold](../../../../pkg/ruleengine/evidence.go) 对完整 5 分钟配额桶的规则。验收时固定第 1、3 桶的投递顺序，确认第 2 桶未产生恢复、第 3 桶产生一次退出，重投两桶不追加动作。反序送达时第 1 桶过旧，不得重新开警。[SecuritySample](../../../../api/proto/iot/event/v1/alarm.proto) 和 [securitySource](../../../../services/rule/internal/service/workflow/domain.go) 按来源区分 device 的设备数与 data 的八个配额范围。QT-9 用契约样例验证消费，QT-8 补齐采样发布与联调。

用 [QuotaSignal.gap.violation.cfg](QuotaSignal.gap.violation.cfg) 复现另一种解读。以下命令在仓库根目录执行，TLC 在第 6 个状态报告 `last=3`、`active=TRUE`，退出码 12。状态数包括初态和两个消费动作，第 4 桶无需到达就能观察到分歧。

```bash
make tools-tla
mkdir -p tmp
d=docs/design/tla/alarm
work=$(mktemp -d "$PWD/tmp/quota-signal.XXXXXX")
java -XX:+UseParallelGC -XX:-UsePerfData -Djava.io.tmpdir="$work" \
  -cp .cache/tools/bin/tla2tools.jar tlc2.TLC -workers 1 -metadir "$work/states" \
  -config "$d/QuotaSignal.gap.violation.cfg" "$d/QuotaSignal.tla"
rmdir "$work/states" "$work"
```

## 其余反例与回归场景

执行 `make tla SPEC=alarm` 同时核验下表配置。每行用「模块名.场景名.violation.cfg」定位配置。复核现有设计或实现时保留原保护，按相同顺序注入事件，断言最右列的结果。表中人为去掉的条件不表示原设计存在对应故障。

| 模块与场景 | 去掉保护后的触发顺序 | 保留保护时应观察到的结果 |
|---|---|---|
| SignalFence.early | 只凭看到旧尾号就放行，新版 CLEAR 先到，旧 RAISE 迟到 | 先开单后解除，各一次 |
| SignalFence.lostwake | 去掉扫描，旧尾号已在库，唤醒后退出且无后续消息 | 恢复后处理完旧前缀，未停用时不空等 |
| IncidentTimer.latch | 手工清除时跳过锁存检查，再报持续异常 | 只记阻断，真实 CLEAR 后才可再次触发 |
| IncidentTimer.race | 补偿查得已到期，接手或消息消费先提交，补偿不重读当前代 | 接手后不再升级，同代也不重复推进 |
| IncidentTimer.original | 第 1 级定时器登记并确认后连续跨过两级截止时刻，处理时仍取定时器代号当作升级级别 | 同一次提交把阶段推进至 2，只有第 2 级进入候选，且第 1 级留下 `COALESCED` 流水 |
| StormBucket.late | 第二个入桶事务晚于封桶且不检查封闭状态 | 旧桶名单不变，迟到项另选开放桶 |
| StormBucket.stale | 领取后父告警触发或实例被接手，按领取结果提交 | 被抑制项暂缓，已接手项取消升级 |
| QuotaSignal.stale | 先消费第 3 桶再重放第 1 桶，移除窗口水位比较 | 水位仍为 3 |
| NotificationIntake.source | 摘要不同的候选先到，不回源就占业务键 | 不匹配项隔离，原意图可正常接管 |
| NotificationIntake.tombstone | 已入箱，本人删除，释放唯一键后重试旧工作 | 删除保持生效，不新增未读 |
| RecipientScope.shift | 排班切换后才解析，按当前时刻查班表 | 使用发生时刻的值班人 |
| RecipientScope.segment | 设备离组再加入，只按当前在组判断 | 旧意图不能重新获准 |
| FrozenDispatch.revision | 已批准挑战，换址后收到旧挑战结果，不校验修订 | 旧结果不能验证新地址 |
| FrozenDispatch.partial | 两项冻结后撤销一项，只查至少一项有效 | 整份原材料禁止再次发送 |
| SendLease.double | 两槽同时读到同一提示，更新时不核对租约 | 一次扣费记录，一个槽获准 |
| SendLease.unknown | 厂商受理，报告丢失，过期后按未受理重新发出 | 保留未知，不能自动发送第二次 |
| ReceiptReconcile.extended | 第二个目标延长总上界，用其延长第一个目标的回证期限 | 第一个目标在自身 72 小时边界后拒收证据 |
| ReceiptReconcile.rollback | 已应用更高修订，旧快照重投，按到达顺序覆盖 | 保留更高修订 |
| ReceiptReconcile.cleanup | 无终局回证，关闭本地到期收尾，推进到最后一个截止时刻 | 未知保持未知，待核验数最终为零 |
| Announcement.withdrawal | 事务外复核后撤回，旧工作不复核修订直接激活 | 保持撤回 |
| Announcement.expansion | 定向公告已生效，新成员加入，仅查当前成员 | 新加入且不在冻结名单的成员不可阅读 |
