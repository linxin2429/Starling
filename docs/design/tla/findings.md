# 存量设计的 22 条反例与处理结论

[0297](../../0297-tla-coverage.md) 记录的 22 条路径已逐项复核。[0300](../../0300-tla-findings.md) 更新设计和有界模型，**没有修改运行代码或启用新契约**。同一问题可有多条轨迹，不能据此统计线上事故。

第一列给出复现顺序、依据及未覆盖条件。最后一列保留原机制或原文强解释的反例，按[运行与复现](README.md#运行与复现)查看轨迹。修订配置检查新的保护，文末的受限对照只隔离触发条件。TLC 命中预期反例也计作检查成功。

**相关决策的状态**（[评审记录](../../0382-adr-review.md)）。[ADR-0069](../../adr/0069-purge-completion-evidence.md) 要求回执能证明零删除并核实在途请求已结束，[ADR-0070](../../adr/0070-matured-timer-replacement.md) 规定已到期 ID 的补投，[ADR-0071](../../adr/0071-ota-stage-admission.md) 规定灰度名额，[ADR-0082](../../adr/0082-outbox-handover-overlap.md) 规定 Outbox 换主时允许的重叠，四项已接受。文件完成与同刻拓扑的 P4 协议修订已确认。[ADR-0083](../../adr/0083-timer-first-content.md) 随后取消定时器同版改内容，也已接受。[ADR-0072](../../adr/0072-connector-write-lease.md) 已退回修改，[ADR-0076](../../adr/0076-timer-intent-receipts.md)、[ADR-0077](../../adr/0077-outbox-publication-handover.md) 已否决。接受只确定规则，实现与验收仍按下文跟踪。

## 实施与验证进度

下一步见[反例治理待实施清单](../counterexample-backlog.md)，按优先级列出剩余工作和验收证据。[0304](../../0304-counterexample-followup.md) 记录已交付的修复与隔离环境实测。原轨迹与受限对照继续保留。

- **实现缺口 10 条**。产品删除空批已复核。定时器两条已由 [0385](../../0385-timer-first-content.md) 修复，同一版本以首次登记为准。接入两条中，旧实例续租已由 [0386](../../0386-connector-lease.md) 阻止，墓碑须经从库确认，签发满 12 小时且键缺失时拒绝续约。在途登记晚到仍会留下无索引的条目，processor 核对节点租约后不再因此漏发离线，是否采用写入截止待定。设备执行两条已由 [0389](../../0389-offline-command-dedup.md) 修复，服务调用的写出结果未知后不再重发。Outbox 的旧主发布与新主重叠，已按 ADR-0082 接受为边界。死信按 [ADR-0084](../../adr/0084-client-side-delivery-limit.md) 保留原消息直到写入成功。归档改为每个修订一行，迟到的旧写不再影响新修订。
- **P4 共 9 条**。见[实施任务与验收](../p4.md#54-反例对应的交付条件)。注销、重算与 OTA 分别需要真实存储终局、最后一次实际写入后的汇总修复、通知与主动查询的联合证据。
- **既有边界 3 条**。保留设备首报合并、脚本并发和 Interest 保留模式。验证乱序、半开及丢失 durable 后的同 ID 重发。恢复须[冻结发布并核实缺口](../../ops/runbooks/mq/iot-mq-pipeline-durable-missing.md)。

## 涉及清理、设备执行或持久结果的路径

| 详细记录 | 可复现条件与后果 | 处理结论与实现差距 | 原反例 |
|---|---|---|---|
| [注销证明](purge/README.md#清除证明使用的零计数可能少计) | 删除提交后、计数保存前退出，重做报告零删除 | ADR-0067 要求整轮实际零删除。[修订模型](purge/TenantProof.cfg)先记可能删除，再核零并收齐明确回执。计数下限为零不够。证明位、逐批许可与轮次判定已实现，对象存储和 TDengine 的旧请求终局证据仍缺 | [FullZeroPass](purge/TenantProof.current.violation.cfg) |
| [清理后重建](purge/README.md#写入副本刷新滞后时设备子表可能重建) | 副本 25 小时未刷新墓碑，复查后收到旧事件，重建子表 | [修订模型](purge/PurgeFence.cfg)等待所有可写实例装入相应代并结清旧写。失联或超时不能代替排空，异常退出后自动取得存储证据仍待验证 | [NoRecreation](purge/PurgeFence.current.violation.cfg) |
| [节点回收与在途登记](access/README.md#在途登记晚于回收生效) | 本地通过，远端登记晚于清理，索引已无法查找该会话 | [目标分片复核](access/NodeWriteLease.cfg)按实际执行时刻拒绝过期写。[同设备未决操作](access/SessionIndex.cfg)也要隔离，防止旧登记或移除晚到，方案已退回，尚未实现。现有保护是 processor [核对会话所在节点的租约](access/ReconnectVerdict.cfg)，残留条目不再压掉离线事件 | [NoReturnAfterReap](access/NodeLease.inflight.violation.cfg) |
| [设备重复执行](command/README.md#下行去重承诺依赖设备保留记录与实际到达时间) | 首次执行丢应答，补发在十分钟内入队，到达时记录已过期 | 已由 [0389](../../0389-offline-command-dedup.md) 修复。服务调用的写出结果未知后[不再重发](command/ServiceOnce.cfg)，不依赖设备记录。属性操作仍会重发，重复执行的结果相同。自定义下行仍为至少一次 | [OneExecution](command/DownlinkWindow.delay.violation.cfg) |
| [去重容量](command/README.md#下行去重承诺依赖设备保留记录与实际到达时间) | 条数或字节超限淘汰了完成记录，窗口内同 ID 又到达 | 同上。调用方重新创建的指令、执行后记账前掉电不在平台保证之内，由业务按[操作号持久判重](../../../sdk/device-go/business_sequence_test.go)或查询实际状态 | [OneExecution](command/DownlinkWindow.eviction.violation.cfg) |
| [OTA 灰度范围](ota/README.md#灰度阶段内可取得升级的设备数) | 首次通知未写出，名额退给 B，A 仍能主动查询 | [修订模型](ota/UpgradeStage.charged.cfg)按通知与主动查询能够覆盖的设备并集限额。准备结果未知也保留名额，准备后掉线的设备仍占名额。待 command 与 ota 联合实施 | [StageExposure](ota/UpgradeStage.current.violation.cfg) |
| [证书宽限](edge/README.md#e2-宽限期内后继另行吊销时轮换判定不一致) | 后继另行吊销，旧判定表允许宽限中的旧证书另签 | 按 ADR-0059 锁内检查旧证书的宽限状态。[后继吊销](edge/Renewal.manual.cfg)不恢复轮换资格。CR-9、CR-10 待实施 | [GraceIsFinal](edge/Renewal.revoked.violation.cfg) |
| [历史重算](edge/README.md#e1-重算的计划范围可能遗漏实际写入) | 两次渲染间换版，写后退出，计划未覆盖实际小时 | [写前核对结果摘要](edge/ReplayPage.changing.cfg)，不一致停止写入。现有修复完成后迟到的写入不会触发再次计算。DP-8 在能证明最终汇总晚于最后落盘前不得开放重算 | [AllHoursRepaired](edge/ReplayPage.deploy.violation.cfg) |
| [文件完成](edge/README.md#e3-按时到达的文件完成请求可能输给到期清理) | 按时收到、HEAD 成功，清理先标记删除 | DO-11 将逐行超时清理推迟至[到期后一小时](edge/DeviceFile.grace.cfg)，之后按锁内状态裁定。[积压跨过清理点](edge/DeviceFile.late.violation.cfg)仍可能失败，协议已写明这一限制 | [TimelyComplete](edge/DeviceFile.delayed.violation.cfg) |
| [产品删除](registry/README.md#延迟处理产品删除时竞态创建设备可能被保留) | 首批迟到导致时间被裁到最近 24 小时，竞态创建的设备留存 | 保持首次立碑冻结的窗口。越界保留、告警、核准后处理，仍有竞态设备则 P-N-2 未通过。[空批复核](registry/DeletionSettlement.cfg)已在同一事务以新语句实现 | [ProductWindowClean](registry/DeletionWindow.contract.violation.cfg) |
| [用量结算](ota/README.md#日末拒绝累计) | 日末只增长拒绝数，刷新已送达，按消息数判新仍少计 | [逐列取大](ota/UsageDay.columns.cfg)覆盖同日单调计数，模型检查消息、拒绝两列。QT-G5 仍须验证其余列、丢键与换主后迟写 | [SettledRejects](ota/UsageDay.current.violation.cfg) |

## 同版定时器替换的两种顺序

同一旧 ID 已到期但未标记完成，此时接受同版本、不同内容的替换。若要求每个到期 ID 均获投递，同时又要求只投新 ID，两个目标不能同时成立。两条轨迹均不依赖网络故障。

[ADR-0070 的裁决](command/TimerReplacement.cfg)采用成功事务锁内的主库时刻。到期前替换只投新 ID。到期后保留旧 ID 的投递依据，同事务写 outbox，已读旧页也沿用原 ID。同版替换则由 [ADR-0083](../../adr/0083-timer-first-content.md) 取消，[默认配置](command/TimerDispatch.cfg)因此同时满足两条性质，下表两条反例保留原行为。

- [同版再登记的返回值](command/TimerResend.cfg)要让登记方知道这个版本还会不会触发。未到期返回原 ID，已到期拒绝。一律拒绝会使新指令先于离线指令写出，按内容判重会漏掉到期消息处理完后入队的指令。
- [扫描进展](command/TimerScan.cfg)要求避免遇锁反复跳过同一到期行。锁等待超时不能推进水位，同页其他条目反复变化不能妨碍稳定行投递。

| 详细记录 | 不同之处 | 结果 | 配置 |
|---|---|---|---|
| [替换先提交](command/README.md#定时器同版本替换的两条承诺冲突) | 扫描尚未读取旧页 | 旧 ID 没有可供后续投递的记录 | [MaturedRetained](command/TimerDispatch.matured.violation.cfg) |
| [扫描先读页](command/README.md#定时器同版本替换的两条承诺冲突) | 旧页已在副本内，替换后才发布 | 新旧 ID 都可能发布，不能据此判定下游一定重复执行 | [OnlyReplacementFires](command/TimerDispatch.replacement.violation.cfg) |

## 时限、文字歧义与已知故障边界

| 详细记录 | 触发条件与可见结果 | 处理结论与实现差距 | 原反例 |
|---|---|---|---|
| [长期暂停](access/README.md#节点回收超过-24-小时后旧进程可以重新登记) | 旧进程未见墓碑，24 小时后恢复并续租 | 暂停时长没有上限。已按[最后一次确认的签发时刻](access/LeaseFailover.cfg)限制续约，键缺失且满 12 小时须重启并换用新的节点 ID。墓碑经从库确认后才清理会话，单次换主不再丢失它 | [NoReturnAfterReap](access/NodeLease.expired.violation.cfg) |
| [节点换主](messaging/README.md#m1-租约检查与发布之间可以换主) | A 核验后换主，取消尚未到达时仍可发送 | 实测旧主可发出已核验的一批，下一批被拒，消费端只接管一次。[ADR-0082](../../adr/0082-outbox-handover-overlap.md) 接受这一重叠，MQ-39 已按此写明。[持久许可方案](../../adr/0077-outbox-publication-handover.md)已否决 | [PublishWithLease](messaging/OutboxRelay.takeover.violation.cfg) |
| [死信转存](messaging/README.md#m2-死信写入之前服务端不放弃消息) | 服务端限制投递次数时，最后一投与通告补转均失败，死信不存在 | [ADR-0084](../../adr/0084-client-side-delivery-limit.md) 改由客户端判断次数，原消息保留到死信写入。[死信流恢复后](messaging/DeadLetter.recovered.cfg)必有结果。原消息超过保留期仍会丢失，由告警提示 | [NeverStranded](messaging/DeadLetter.advisory.violation.cfg) |
| [指令归档](ingest/README.md#指令归档的修订) | 同一指令共用一行时，超时后仍生效的旧写最后落盘，归档修订倒退 | 断连无法证明旧写结清，TD-25 改为[每个修订写一行](ingest/CommandHistory.cfg)，查询取最大修订。已在真实 TDengine 上扣留旧写验证 | [MonotoneHistory](ingest/CommandHistory.inflight.violation.cfg) |
| [兴趣保留](operations/README.md#放流后丢失消费者) | 丢失一个 durable，另一读者确认，保留失去保障 | 按 P3 §6.2 冻结发布与派发，核准缺口与损失后恢复。单 Pod 退出不等同于丢失 durable，补建不能证明补齐 | [NoSilentLoss](operations/InterestCutover.disappeared.violation.cfg) |
| [告警解除](alarm/README.md#配额告警的解除条件) | 忽略断档后首个完整低值桶会错过唯一的解除样本 | 断档中止连续计数，当前可信桶可重新计为第一桶。配额 ≤ 80% 即解除，与规则引擎一致。P4 新来源及范围待接通 | [CompleteLowClears](alarm/QuotaSignal.gap.violation.cfg) |
| [拓扑同刻](edge/README.md#e4-同一接收时刻的拓扑请求缺少次序约定) | 同刻挂载与解除反序提交，不能还原到达先后。代注册还可能[再次换掉密钥](edge/Registration.tied.violation.cfg) | GW-4 按[同一微秒首个成功提交](edge/TopologyOrder.simultaneous.cfg)固定归属。后续同刻请求已满足则成功，冲突回 409。[同刻代注册](edge/Registration.simultaneous.cfg)最多换代一次，最新请求遇 409 用新 `id` 重试 | [LatestSuccess](edge/TopologyOrder.tied.violation.cfg) |
| [设备首报](registry/README.md#首条落库的状态不一定是在线) | 上线先产生、离线先提交 | [状态图](../device.md)按提交后可见状态表达，首次可为在线、休眠或离线。迟到上线可提前激活时间，不倒退较新状态 | [FirstEdgeInDiagram](registry/DeviceStatus.diagram.violation.cfg) |
| [脚本并发](rule/README.md#熔断阈值与实际资源失败次数) | 第五次失败打开熔断，已准入的另一批还能失败 | 默认连续 5 次约束熔断时机。G5 核对新批拒绝和半开探测，在途批的实际损耗另计，六也不是多条批的一般上界 | [FivePhysicalFailures](rule/ScriptBreaker.inflight.violation.cfg) |

## 相同性质在哪些条件下成立

以下 19 份正向配置与上表 22 条路径按同一模块、同一性质配对。节点、定时器和下行各有两条路径共用一份对照。条件只用于隔离差异，不代表生产环境已满足，也不构成修订方案。

| 对照配置 | 限定的输入、顺序或解释 |
|---|---|
| [TenantProof.counted](purge/TenantProof.counted.cfg) | 非空删除批的计数均能保存 |
| [PurgeFence.refreshed](purge/PurgeFence.refreshed.cfg) | 最终复查前写入副本已刷新墓碑 |
| [NodeLease.window](access/NodeLease.window.cfg) | 回收时没有登记在途，墓碑仍有效 |
| [DownlinkWindow.retained](command/DownlinkWindow.retained.cfg) | 去重记录未淘汰，补发到达时仍在窗口内 |
| [UpgradeStage.notify](ota/UpgradeStage.notify.cfg) | 设备仅经通知获取参数，不主动查询 |
| [Renewal](edge/Renewal.cfg) | 后继未在前一证书宽限期间被单独吊销 |
| [ReplayPage](edge/ReplayPage.cfg) | 两次渲染之间脚本未换版 |
| [DeviceFile](edge/DeviceFile.cfg) | 有效期内收到的完成请求未跨到期点处理 |
| [DeletionWindow.timely](registry/DeletionWindow.timely.cfg) | 首批在 24 小时内提交，后续批次可跨界 |
| [UsageDay.timely](ota/UsageDay.timely.cfg) | 日末首次采样前，最后一次拒绝增量已刷新 |
| [TimerDispatch.before-due](command/TimerDispatch.before-due.cfg) | 允许同版替换，且仅在旧 ID 到期前提交 |
| [OutboxRelay.coordinated](messaging/OutboxRelay.coordinated.cfg) | 在旧批退出后交接 |
| [DeadLetter.recovered](messaging/DeadLetter.recovered.cfg) | 死信流反复可用，原消息没有超过保留期 |
| [CommandHistory](ingest/CommandHistory.cfg) | 每个修订写自己的一行 |
| [InterestCutover](operations/InterestCutover.cfg) | 放流前建齐读者，放流后匹配的 durable 保持存在 |
| [QuotaSignal](alarm/QuotaSignal.cfg) | 断档后的首个完整低值桶可以作为新连续段的第一桶 |
| [TopologyOrder](edge/TopologyOrder.cfg) | 两个请求具有不同的接收时刻 |
| [DeviceStatus.start-first](registry/DeviceStatus.start-first.cfg) | 同代上线先提交，后续事件仍可乱序接收和重投 |
| [ScriptBreaker.serial](rule/ScriptBreaker.serial.cfg) | 同一脚本只有一个并发槽 |
