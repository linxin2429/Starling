# 存量设计的反例与待决事项

本清单来自[验证索引](README.md)中的有界模型，按后果和证据类型分组。22 行分别对应 22 份可重放配置。**每行都保留所研究机制的保护。** 对文档有两种解释的项目，明确指出所取解释。其余人为拆掉保护的测试不列入本清单。

点击第一列查看前提、动作顺序、相关实现或设计章节，点击最后一列取得完整配置。按[运行与复现](README.md#运行与复现)的命令可查看 TLC 轨迹。这里没有修改原设计、确定修复方案或把模型轨迹当成生产事故。

## 涉及清理、设备执行或持久结果的路径

| 详细记录 | 可复现条件与后果 | 集中复核时需要判明 | 配置 |
|---|---|---|---|
| [注销证明](purge/README.md#清除证明使用的零计数可能少计) | 删除提交后、计数持久化前退出，重做报告零删除。已经删除数据的一轮可被当成零删除轮 | 证明要求实际零删除，还是仅依据保守下限和剩余行数 | [FullZeroPass](purge/TenantProof.current.violation.cfg) |
| [清理后重建](purge/README.md#写入副本刷新滞后时设备子表可能重建) | 写入副本持续 25 小时未刷新墓碑，其他副本完成复查。此时仍可写入的旧副本收到可重放的旧事件，子表可能被建回 | 完成证明需要哪些仍能写入的副本参与，怎样判定追平 | [NoRecreation](purge/PurgeFence.current.violation.cfg) |
| [节点回收与在途登记](access/README.md#在途登记晚于回收生效) | 本地复核时有租约，登记写入晚于立碑及索引清理，在默认操作时限内可出现指向已回收节点的会话 | 回收与登记以哪一步为生效点，剩余索引能否找回该条目 | [NoReturnAfterReap](access/NodeLease.inflight.violation.cfg) |
| [设备重复执行](command/README.md#下行去重承诺依赖设备保留记录与实际到达时间) | 首次执行应答丢失，补发在十分钟内入队，实际到设备时去重记录已到期，可再次执行 | 截止约束的是入队、写出还是设备处理 | [OneExecution](command/DownlinkWindow.delay.violation.cfg) |
| [去重容量](command/README.md#下行去重承诺依赖设备保留记录与实际到达时间) | 设备在窗口内因条数或容量淘汰旧完成记录，同一 ID 重投仍可能再执行 | 设备侧一次执行承诺适用的流量与持久化条件 | [OneExecution](command/DownlinkWindow.eviction.violation.cfg) |
| [OTA 灰度范围](ota/README.md#灰度阶段内可取得升级的设备数) | 首次通知确定未写出，Jobs 释放阶段名额，设备仍可凭模块占用主动获取升级。名额一台时两台可取得参数 | 阶段上限统计在途行、已通知设备还是取得升级参数的设备 | [StageExposure](ota/UpgradeStage.current.violation.cfg) |
| [证书宽限](edge/README.md#e2-宽限期内后继另行吊销时轮换判定不一致) | 后继证书另行吊销，按判定表旧证书在宽限期内还能发起下一轮，和 ADR-0059 约定冲突 | 后继失效时旧证书的宽限状态是否仍决定轮换资格 | [GraceIsFinal](edge/Renewal.revoked.violation.cfg) |
| [历史重算](edge/README.md#e1-重算的计划范围可能遗漏实际写入) | 两次渲染间发布新版脚本，实际落盘小时不同于计划，进度提交前退出后终态修复漏掉实际小时 | 两次渲染的版本依据及修复区间证据 | [AllHoursRepaired](edge/ReplayPage.deploy.violation.cfg) |
| [文件完成](edge/README.md#e3-按时到达的文件完成请求可能输给到期清理) | 完成请求在期限内到达且 HEAD 成功，到期扫描先提交删除标志，后续完成无法转为 READY | 接收时刻和锁内状态的优先级 | [TimelyComplete](edge/DeviceFile.delayed.violation.cfg) |
| [产品删除](registry/README.md#延迟处理产品删除时竞态创建设备可能被保留) | 首次处理迟到，24 小时裁剪改变删除窗口下界，五分钟内竞态创建的设备可被保留 | P-N-2 的适用时限及迟到后的保留与人工核实条件 | [ProductWindowClean](registry/DeletionWindow.contract.violation.cfg) |
| [用量结算](ota/README.md#日末拒绝累计) | UTC 日末采样后仅拒绝数增长，后续刷新已送达，按消息数判新仍少计拒绝 | 比较整组绝对值时哪一列能表示最新提交 | [SettledRejects](ota/UsageDay.current.violation.cfg) |

## 同版定时器替换的两种顺序

同一旧 ID 已到期但未标记完成，此时接受同版本、不同内容的替换。若要求每个到期 ID 均获投递，同时又要求只投新 ID，两个目标不能同时成立。两条轨迹均不依赖网络故障。

| 详细记录 | 不同之处 | 结果 | 配置 |
|---|---|---|---|
| [替换先提交](command/README.md#定时器同版本替换的两条承诺冲突) | 扫描尚未读取旧页 | 旧 ID 没有可供后续投递的记录 | [MaturedRetained](command/TimerDispatch.matured.violation.cfg) |
| [扫描先读页](command/README.md#定时器同版本替换的两条承诺冲突) | 旧页已在副本内，替换后才发布 | 新旧 ID 都可能发布，不能据此判定下游一定重复执行 | [OnlyReplacementFires](command/TimerDispatch.replacement.violation.cfg) |

## 时限、文字歧义与已知故障边界

| 详细记录 | 触发条件与可见结果 | 仍需区分的范围 | 配置 |
|---|---|---|---|
| [长期暂停](access/README.md#节点回收超过-24-小时后旧进程可以重新登记) | 旧实例一直未观察到墓碑，超过 24 小时才恢复，以原身份续租和登记 | 是否有独立的进程最长暂停或退出保证 | [NoReturnAfterReap](access/NodeLease.expired.violation.cfg) |
| [节点换主](messaging/README.md#m1-租约检查与发布之间可以换主) | A 核验后换主，尚未处理取消时 A 仍可发出该批 | MQ-39 的批次入口约束与发送瞬间独占不同，未证明重复副作用 | [PublishWithLease](messaging/OutboxRelay.takeover.violation.cfg) |
| [死信补转](messaging/README.md#m2-最后一投和通告补转都失败) | 最后一投与通告补转先后失败，处理已结束但死信不存在 | MQ-50 补转和业务对账分别能保证什么 | [AlwaysArchived](messaging/DeadLetter.advisory.violation.cfg) |
| [指令归档](ingest/README.md#指令流水的已知残余) | 任期检查后旧主在途写晚于新主落盘，历史表显示较低修订 | data 已说明此风险，未证明指令主记录倒退 | [MonotoneHistory](ingest/CommandHistory.inflight.violation.cfg) |
| [兴趣保留](operations/README.md#放流后丢失消费者) | 放流后丢失一个 durable，另一读者确认，流不再保证保留 | P3 契约已声明的损失边界，不能把 Pod 退出等同于删除 durable | [NoSilentLoss](operations/InterestCutover.disappeared.violation.cfg) |
| [告警解除](alarm/README.md#配额告警的解除条件) | 若将断档后第一个完整低值桶也视作不许解除，配额模板可能不再收到下一份回落样本 | 跳窗规则和单桶解除条件的解释，未证实运行时误判 | [CompleteLowClears](alarm/QuotaSignal.gap.violation.cfg) |
| [拓扑同刻](edge/README.md#e4-同一接收时刻的拓扑请求缺少次序约定) | 相同接收时刻的挂载和解除反序提交，最终归属未随最后到达请求 | 同刻没有约定全序，按接收先后是额外期望 | [LatestSuccess](edge/TopologyOrder.tied.violation.cfg) |
| [设备首报](registry/README.md#首条落库的状态不一定是在线) | 上线先产生，离线先提交，首次持久状态可直接为离线 | 状态图表达生产次序还是可见状态 | [FirstEdgeInDiagram](registry/DeviceStatus.diagram.violation.cfg) |
| [脚本并发](rule/README.md#熔断阈值与实际资源失败次数) | 第五次失败触发熔断时另一批已在执行，随后仍有第六次资源失败 | 开始拒绝新批的阈值和实际失败总数上界 | [FivePhysicalFailures](rule/ScriptBreaker.inflight.violation.cfg) |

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
| [TimerDispatch.before-due](command/TimerDispatch.before-due.cfg) | 同版替换仅在旧 ID 到期前提交 |
| [OutboxRelay.coordinated](messaging/OutboxRelay.coordinated.cfg) | 在旧批退出后交接 |
| [DeadLetter.backup](messaging/DeadLetter.backup.cfg) | 通告送达，原文可取，补转可提交 |
| [CommandHistory.drained](ingest/CommandHistory.drained.cfg) | 换主时旧主的在途写已全部结束 |
| [InterestCutover](operations/InterestCutover.cfg) | 放流前建齐读者，放流后匹配的 durable 保持存在 |
| [QuotaSignal](alarm/QuotaSignal.cfg) | 断档后的首个完整低值桶可以作为新连续段的第一桶 |
| [TopologyOrder](edge/TopologyOrder.cfg) | 两个请求具有不同的接收时刻 |
| [DeviceStatus.start-first](registry/DeviceStatus.start-first.cfg) | 同代上线先提交，后续事件仍可乱序接收和重投 |
| [ScriptBreaker.serial](rule/ScriptBreaker.serial.cfg) | 同一脚本只有一个并发槽 |
