# 数据归档、上行证明与周期计算

在仓库根目录运行 `make tla SPEC=ingest`。20 个默认配置检查当前设计的业务性质，另有 1 个受限工况对照、28 个移除保护的反例和 1 个[保留全部保护的反例](#指令流水的已知残余)。表内为 TLC 在各默认配置下实际探索的不同状态数，最后一列给出能复现问题的交错与应保留的行为。各模块开头标注主要代码位置。

## TLA+ 模型

### 归档、补偿和重放

对应 [data](../../data.md) §6～7 与 [P3 数据分析](../../p3-data.md) §4～6。写入按逻辑主键相同、重试字节不变建模。真实库的冲突合并规则、物理连接取消时延及驱动行为需在集成环境验证。

| 模型与章节 | 规模 | 业务性质 | 状态数 | 故障场景 |
|---|---|---|---:|---|
| [ArchiveWrite](ArchiveWrite.tla) · data §6.1、P3 §5.4、5.6 | 1 条消息、普通表和资格镜像 2 组 | `CompleteBeforeAck` 置位和确认前两组都已写入 | 13 | 普通表成功，镜像超时后退出。重投只覆盖同一键，不能仅凭普通表确认 |
| [WriterGate](WriterGate.tla) · data §6.2、7.1 | TDengine 与另 1 项暂停原因、2 次探测、3 批实写 | `AllReasons` 任一原因仍在就暂停，`ActualWrites` 关闭前必须实写 | 12 | 磁盘满但读正常，先恢复另一个依赖，再让两次读探测成功。读成功只能进入恢复期 |
| [CommandHistory](CommandHistory.tla) · data §6.3 | 同一指令的 2 个修订、2 任 leader | `NoStalePermit` 换主后旧任期不能通过新的写前校验 | 30 | 旧主预读后暂停，换主后才尝试取得许可，应失败。已获许可的在途写另见下节 |
| [SchemaRequests](SchemaRequests.tla) · data §6.5、7.2 | 同一表 2 次请求、可交错的处理结果 | `NoLostRequest` 已处理序号落后时保持待办 | 14 | 领取 1 后到来 2，随后提交 1 的成功或失败。请求 2 仍须等待自身处理 |
| [ReplayBatch](ReplayBatch.tla) · data §6.9～6.10、7.3 | 1 个任务、1 条可重放死信 | `DeleteAfterCount` 只有确认且已提交计数的旧死信可删 | 29 | 发布后退出或取消，未计数的原条目保留。重试相同发布键，确认计数后再清理 |
| [ArchiveCheck](ArchiveCheck.tla) · P3 §5.5 | 1 条已存在记录、恢复前中后 3 个修订 | `NoFalseMissing` 恢复期间空读不能判为缺失 | 21 | 读前正常，恢复中读空，读后恢复完成。即使两端均可用也应因修订变化返回未知 |
| [Connectivity](Connectivity.tla) · P3 §4.1 | 2 个会话代次，每代 3 种状态 | `NoOldEvidence` 已过期的连接状态不能靠低代或重复对复活 | 127 | 新代上线后超过最大间隔，再收旧代离线或重复上线。状态保持未知 |
| [ExportTask](ExportTask.tla) · P3 §6.2 | 2 个执行者、1 批暂存、1 片上传 | `FrozenPart` 同一步不能换已上传的字节，`SingleTerminal` 成功须有选定对象、无取消且只扣一次配额 | 112 | 两个 Prepare 返回不同内容，后到的旧结果不能改清单。Complete 已生效但响应丢失，重查 Head 后和取消竞争，取消先提交则不能成功 |

### 指令流水的已知残余

[data §6.3](../../data.md) 已说明，TDengine 接收请求后，即使旧 leader 断开连接，仍可能在新 leader 写入后才落盘。这个场景保留设计中的任期校验。`MonotoneHistory` 表达更强的期望，即已写入的最大修订不会被覆盖为更低修订。现有设计未承诺此性质。

[CommandHistory.drained.cfg](CommandHistory.drained.cfg) 只限制换主时机，要求交接时旧主没有在途写入。TLC 检查了 24 个不同状态，`NoStalePermit` 和 `MonotoneHistory` 均通过。逐状态复核确认旧主预读后换主、修订 1 先落盘再交接、修订 2 写入生效或未生效均可达。断开连接本身不能保证满足这一对照条件。

在 [CommandHistory.inflight.violation.cfg](CommandHistory.inflight.violation.cfg) 中 `CheckTerm = TRUE`。TLC 单线程复核得到以下 8 个状态，`stalePermit` 始终为假。

| 状态 | 操作 | 流水行修订 | 曾生效的最大修订 |
|---|---|---:|---:|
| 1 | 初始无记录 | 0 | 0 |
| 2～3 | 旧主预读，任期校验通过，修订 1 的请求在途 | 0 | 0 |
| 4 | 旧主失去租约，新主接管 | 0 | 0 |
| 5～6 | 新主预读，任期校验通过，发出修订 2 | 0 | 0 |
| 7 | 修订 2 先落盘 | 2 | 2 |
| 8 | 修订 1 晚到并覆盖 | 1 | 2 |

可用以下命令单独查看轨迹。在仓库根目录先执行 `make tools-tla`，TLC 应报告 `Invariant MonotoneHistory is violated` 并返回 12。

```bash
mkdir -p tmp
work=$(mktemp -d "$PWD/tmp/ingest-check.XXXXXX")
d=docs/design/tla/ingest
java -XX:+UseParallelGC -XX:-UsePerfData -Djava.io.tmpdir="$work" \
  -cp .cache/tools/bin/tla2tools.jar tlc2.TLC -workers 1 -metadir "$work/states" \
  -config "$d/CommandHistory.inflight.violation.cfg" "$d/CommandHistory.tla"
```

影响限于时序历史投影可能落后于 command 主库。不能据此推断 PG 回退、设备重复执行或线上已发生覆盖。设计以 command 的 PG 为准，用 G4 一致性检查统计。[实库测试](../../../../services/data/server/cmdlog_integration_test.go)在驱动边界延迟旧写，真实 TDengine 先保存修订 6 又被修订 5 覆盖。[只读核对与恢复](../../../ops/command-log-recovery.md)使用权威投影夹具，未验证从真实 command 主库导出、服务端已经收到写入后自然断连的行为或任期自动隔离。

### 上行、读取与恢复

对应 [上行设计](../../p3-ingest.md)、[恢复手册](../../p3-ingest-recovery.md)、[数据分析](../../p3-data.md)及 [ADR-0053](../../../adr/0053-p3-ingest-evidence.md)。各模块在不同提交点切开，前一段的结论作为后一段的输入，未对所有服务做笛卡儿积。

| 模型与章节 | 规模 | 业务性质 | 状态数 | 故障场景 |
|---|---|---|---:|---|
| [PlanRetirement](PlanRetirement.tla) · 上行 §3～4、8.1 | 同代同一位置、2 个处理者及完整候选 | `StableBytes` 同一原输入只发布一种字节和资格 | 232 | B 读旧 guard，A 发布。推进边界并清头后，B 重建另一头。旧 guard 校验必须拒绝 B |
| [ReplayFence](ReplayFence.tla) · 上行 §2.2、4.2 | 原 U 已证，1 个重放请求和竞争者，2 个后续位置 | `RetiredReplayProven` 关闭后新增的重放位置不能越过已证前缀 | 47 | 为下一位置登记保护，竞争者占位且完成，原位关闭。迟到请求必须因流尾已变而失败 |
| [WindowCoverage](WindowCoverage.tla) · 上行 §5、8.1、数据 §5.6、恢复 §3.1 | U、R 各 2 项，E 3 项，可丢失首个 E | `NoHoles` 关闭须 U、R 齐全，读取再要求 E 齐全。 `WitnessBeforeRepair` 须有映射及新位凭证。 `AdvanceAfterProof` 同代扫描反复成功提交时，全齐后最终就绪 | 3546 | 倒序重复交付，不能只看最大位置。重放完成但无映射不能补旧位。缺位迟到后须继续折叠 |
| [ReadCut](ReadCut.tla) · 上行 §5.2、数据 §5.2 | 2 个原分区、同毫秒同列 2 个点 | `FixedFirstRead` 同一初算不纳入超过原分区截点的后到值 | 4 | U 为 (2,1)，第二分区的序号 2 转投第一事件分区。即使接收更晚，重读仍取原值 |
| [RecoveryOrder](RecoveryOrder.tla) · 恢复 §2、3.2、4.3 | 1 份双人订单、2 种动作、0/302/303/900 秒 | `OldTimelineReplayed` 须回放到旧主位置，`DisjointModel` 新语义严格越过旧采样上界 | 63 | 落后备库提升后写入新 WAL 不能补旧回放。核准物模型恰在 302 秒时仍须拒绝 |
| [RecoveryChain](RecoveryChain.tla) · 恢复 §4.1～4.2 | 2 租户、2 个候选新代 | `SingleBaseline` 所有永久缺口归档属于唯一登记新代 | 30 | 绑定 X，提交首租户后中断。换 Y 的审批重试不能沿用 X 的进度 |
| [RollupSchedule](RollupSchedule.tla) · 数据 §7.1 | 1 个产品、2 个启用修订 | `CurrentSchedule` 只承认当前计划的登记响应 | 28 | 首次登记后停用并重启，迟到的首次登记回包不能启用新修订 |
| [RollupPublish](RollupPublish.tla) · 数据 §7.2～7.4 | 1 个窗口、2 个修复目标、每代 2 页 | `CompleteGeneration` 只发布已全部写入并确认的代，`NoStalePublish` 目标变更后不再新发布旧代 | 897 | 封页后缺一批确认不能切换。修复序号升高后，迟到旧写只能影响旧代，已发布指针可保留至新代完成 |

### 授权与实际效果

对应 [P3 既有服务接入](../../p3-integration.md)、[规则运行时](../../rule-runtime.md) §4.4～4.5 及 [数据分析](../../p3-data.md) §5.4。

| 模型与章节 | 规模 | 业务性质 | 状态数 | 故障场景 |
|---|---|---|---:|---|
| [GrantReview](GrantReview.tla) · 接入 §3.2 | 1 份原授权、任一代次变化、1 个在途复核 | `OriginalOnly` 只用原代，`NoRevival` 已知撤销后不复活，`UnexpiredLease` 复核发起后至多 5 秒 | 49 | 撤销再复启、撤销广播先于旧响应、响应处理前到期，三种情况分别阻断旧授权 |
| [Membership](Membership.tla) · 接入 §4.1～4.3 | 1 个来源、1 个目标，各有移出重入 | `OriginalSegments` 原动作不能借新成员段放行 | 179 | 暂停目录同步，移出再加入同一来源或目标，一次追齐，检查原段已失效 |
| [LatestProof](LatestProof.tla) · 接入 §4.6 | 1 个暖键字段、2 毫秒、2 个合格来源和缺资格值 | `NoReissue` 同毫秒撤证不能恢复 | 11 | A、B、A 依次写同毫秒，或脚本写普通值后中断，再重投 A。仍须等严格更新的合格值 |
| [RuleWrite](RuleWrite.tla) · 接入 §6.2～6.3 | 1 条规则指令、最多 2 个写出代次 | `NoAutomaticDuplicate` 同一指令的自动尝试至多 1 次生效 | 15 | 发送生效后丢确认或遗留 SENDING，刷新会话不得自动再发。明确写前拒绝可重新领取 |

## 验证边界

- 安全性允许任意停顿、迟到及重投。无持久变化的中断用停顿表示，可能部分生效的外部调用分开表示。所有模型均允许持久故障，不假设缺失消息最终补齐或租约最终获取。
- `WindowCoverage` 保留数据库持续或间歇不可用的轨迹。只有成功提交同代扫描才翻转 `scanTick`，读取缺位或漏掉某一轮也记录扫描。仅当此位无限次翻转时，要求证据齐全的轮次最终就绪。若永久停写，即使全齐也可能停在 E 阶段。关闭复查的反例在 U 尚未齐全时搁置该轮，补齐后扫描仍反复提交，阶段却停在 U。
- 上行模型在同一已激活来源代工作，计划头代表足以核实全部分片的记录，关闭时假设 U、R 已证。固定窗口不验证上界采样算法、跨代拓扑、文件存储可靠性或 PG 与总线同时回退。恢复订单只表示经授权的停写现场，不验证签名与真实时钟。
- 汇总省略名册摘要、配额计算、永久坏批处理和对象存储生命周期。导出从初始化完成后开始，将分片完成和 Head 的肯定结果合并为同一动作，省略文件格式、下载授权与清理。数值插值、单次静态查询和展示不单独建模。
- 授权模型只检查已知撤销与取得快照时的版本，未收到的撤销可有在途窗口。成员段用两端各自的变更序号表达已处理的连续前缀。最新值模型假定已完成冷回填且两次采样均晚于安全下界。指令效果限平台自动写出，不覆盖设备 QoS 重传和人工补偿。
