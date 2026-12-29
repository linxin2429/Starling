# 规则求值、调度、转发、托管订阅与脚本执行

## TLA+ 模型

从仓库根目录执行 `make tla SPEC=rule`。每行链接到对应的原设计和可执行模型。状态数为默认配置的不同状态数，反例配置单独检查。**脚本熔断有一项在现行设计下可重现的边界问题**，详见下节。

| 原设计 | 模型与参与者 | 检查的业务性质 | 状态数 |
|---|---|---|---:|
| [规则服务](../../rule.md) §6.1～6.3、7.1～7.2 | [CatalogFence](CatalogFence.tla)，两副本、一次新增绑定、两个选版时刻 | `SelectionMatchesInterval` 确保旧目录的负匹配和新目录的命中都符合发布区间 | 345 |
| [规则服务](../../rule.md) §6.5、[运行时](../../rule-runtime.md) §8 | [RuleDecision](RuleDecision.tla)，两副本、两个输入竞争同一计数，每次产生两个分支 | `ExactlyOneUpdate` 每个已决键只累加一次，`AckHasBothBranches` 确认前两个意图均已提交，`ProjectionOrdered` 驻留缓存不倒退 | 717 |
| [规则服务](../../rule.md) §6.7、7.4～7.5 | [ActionJoin](ActionJoin.tla)，两个已选分支、各两次结果修订 | `JoinOnce` 要求甲有受理证据且乙有成功证据才放行，后继只创建一次 | 64 |
| [规则服务](../../rule.md) §6.6、7.3、[运行时](../../rule-runtime.md) §6～7、[持久等待](../../p3-scheduler.md) §3、7.2 | [WaitProof](WaitProof.tla)，一个对象、两代等待、每代一个可选的同刻中断 | `VerifiedTransition` 约束代次、到期证明和先处理已提交的有效同刻观测，覆盖触发和恢复 | 1572 |
| [日历与对账](../../p3-scheduler.md) §5、7.2、13.1 | [CronHistory](CronHistory.tla)，一个计划键、两版、最多三个流水序号 | `ContiguousHistory` 可见前缀无未决项，`PublishedByOwnAck` 不串用旧确认，`CatchUp` 持续可对账时最终追齐已定案前缀 | 326 |
| [转发](../../rule-sink.md) §3.2、4.2、5.1、7.1、[规则服务](../../rule.md) §7.5 | [SinkDelivery](SinkDelivery.tla)，一个非幂等目标、两代凭据、至多两次尝试 | `AuthorizedStart` 外发前已有 PubAck、接管及当前凭据的试连证据，`AtMostOneEffect` 写出不明不会导致二次生效 | 100 |
| [转发](../../rule-sink.md) §7.2 | [SinkCircuit](SinkCircuit.tla)，同一目标的两个探测者 | `CurrentProbe` 只有一个有效探测者，旧探测不能替新探测关闭熔断 | 11 |
| [托管订阅](../../rule-sink.md) §9.1～9.2、10.3 | [SubEvidence](SubEvidence.tla)，一张票据、两个并发握手、两个相同消息 ID 的物理序号 | `SingleRedemption` 限制票据只能兑换一次，`ReadHasEvidence` 要求正式序号有接收证据且授权连续 | 864 |
| [托管订阅](../../rule-sink.md) §9.2～9.3、10.2 | [SubCursor](SubCursor.tla)，一个组、两个位置、每个位置两次领取，一次 ACL 更新及一次缺口处置 | `ContinuousPrefix` 锚点后只累计连续确认，`OnlyCurrentReceipt` 拒绝重领前的回执 | 244 |
| [脚本](../../script.md) §6.1、6.3、7.1 | [ScriptBreaker](ScriptBreaker.tla)，重启后一个副本、同一脚本两个槽位 | `AdmissionStopped` 打开后拒绝普通新批，`UniqueProbe` 半开时只有一个探测，另查下节的物理失败总数 | 58 |
| [脚本](../../script.md) §6.2、7.2、[ADR-0048](../../../adr/0048-pipelined-script-inputs.md) | [ScriptPipeline](ScriptPipeline.tla)，单槽一批三条输入 | `CleanSlot` 有未取结果时不复用，`NoLostReply` 退出前已写出的结果不误记失败，`OverdueStops` 超过硬时限的子进程最终停止 | 29 |

## 现行设计待核定项

### 熔断阈值与实际资源失败次数

[脚本设计](../../script.md) §7.1 写明副本重启后一个失控脚本“最多再造成 5 次资源类失败即重新打开”。§6.3 允许同一租户同时使用两个执行槽位。§6.1 在加载前复核熔断，在拿到结果后更新计数。打开熔断时，另一个槽位中已执行的批可能尚未返回。

[原协议检查配置](ScriptBreaker.inflight.violation.cfg) 与 [默认配置](ScriptBreaker.cfg) 都用 `Fault = "none"`。前者单独检验“第一次冷却之前，同一脚本在此副本实际发生的资源类失败总数最多为五”。`failures` 统计物理结果，达到六后饱和，不等同于熔断器内部样本数。单线程 TLC 返回 12，违反 `FivePhysicalFailures`，轨迹共 13 个状态。

[单槽串行对照](ScriptBreaker.serial.cfg) 以相同的 `Fault = "none"` 和 `FivePhysicalFailures` 检查只有一个可用槽位、每批只有一条输入的受限工况。TLC 遍历 24 个不同状态，性质成立。单线程导出的状态 11 显示首次冷却前已发生 5 次失败，熔断打开且没有在途批。该对照仅改变槽位集合，保留全部动作和失败计数，可以区分串行达到阈值与现行双槽并发的结果。

双槽反例的状态如下。

| 状态 | 动作 | 实际资源失败次数 | 已开始且未返回的槽位 | 熔断 |
|---|---|---:|---|---|
| 1 | 重启，无历史状态 | 0 | 无 | 关闭 |
| 2～9 | 槽位 1 连续四次分别开始单条批、返回资源失败 | 4 | 无 | 关闭 |
| 10～11 | 槽位 1 和 2 分别开始同一脚本的单条批 | 4 | 1、2 | 关闭 |
| 12 | 槽位 1 先失败 | 5 | 2 | 打开 |
| 13 | 槽位 2 后失败，期间无新准入、冷却或探测 | 6 | 无 | 打开 |

**影响与证据边界。** 第五个结果到达时仍可按期打开，打开后不再接纳普通新批的性质也成立。按实际资源消耗估算上界时，已获准的另一条仍可能造成一次额外失败。六是此轨迹的可达值，不能从单条批模型推出多条批的一般上界。现有文字若只约束打开时机，该轨迹不违反它。后续需要分别明确触发阈值与在途损耗的验收口径。

实现核对位置为 [admission.go](../../../../services/script/internal/biz/admission.go) 的 `admission`、[execute.go](../../../../services/script/internal/biz/execute.go) 的 `dispatch` 和 `batchRun.run`、[breaker.go](../../../../services/script/internal/biz/breaker.go) 的 `begin` 和 `complete`。准入与结果计数在不同步骤，已打开时返回拒绝不能撤回已执行的资源消耗。实现回归场景可在前四次资源失败后，以屏障让两个同键单条批都进入执行，再依次放行两个失败结果，分别检查打开时刻、物理失败数和下一次准入。本次仅核对代码路径和模型，未注入真实进程故障。

从仓库根目录获取完整轨迹。正常复现时 TLC 以 12 退出。

```bash
make tools-tla
mkdir -p tmp
(
  work=$(mktemp -d "$PWD/tmp/rule-trace.XXXXXX") || exit 1
  trap 'rm -r -- "$work"' EXIT
  spec_path=docs/design/tla/rule/ScriptBreaker
  java -XX:+UseParallelGC -XX:-UsePerfData -Djava.io.tmpdir="$work" \
    -cp .cache/tools/bin/tla2tools.jar tlc2.TLC -workers 1 -metadir "$work" \
    -config "$spec_path.inflight.violation.cfg" "$spec_path.tla"
)
```

## 去掉保护后的反例与回归场景

下表均为故意引入的错误。每行给出文件名中 `<模块>.` 与 `.violation.cfg` 之间的场景名，按相同时序验证实现时应断言原保护生效。

| 模块 | 场景与触发顺序 | 应验证的结果 |
|---|---|---|
| CatalogFence | `inclusive` 让旧租约右端等于切换点，`cut` 让续约先把上界推到 3 再请求于 2 切换 | 旧副本不能对切换点做负匹配，切换点不能早于已授上界 |
| RuleDecision | `inbox` 提交后丢响应再投相同输入，`revision` 两副本同版本提交不同输入，`ack` 提前确认，`cache` 先投影修订 2 再投影 1 | 首次决定保留，冲突重算，分支齐全，缓存不倒退 |
| ActionJoin | `accept` 两者只受理，`reapply` 甲受理、乙成功后再到甲的更高修订 | 前者不放行，后者只更新摘要 |
| WaitProof | `clock` 无证明时本地时钟到期，`stale` 第一代撤销后到期通知与第二代竞争，`point` 截止同刻的有效中断先提交 | 不伪造证明，不消费新代，中断优先于触发或恢复 |
| CronHistory | `gap` 第一条待发时换版追加缺口，`hint` 提示先于记账，`stale` 旧确认晚于新待发，`scan` 丢失全部提示 | 不越过未决序号，不用提示或旧回执定案，独立扫描恢复已定案前缀 |
| SinkDelivery | `handoff` 只接管未取得 PubAck，`test` 试连后换凭据，`retry` 非幂等写已生效而响应丢失 | 前两者不得发起写出，结果不明不得盲重发 |
| SinkCircuit | `lock` 两副本并发抢探测，`owner` 首个探测租约到期、第二个领取后首个才报成功 | 维持唯一探测权，过期结果不改变新周期 |
| SubEvidence | `ticket` 并发握手同时读到未消费票据，`seq` 索引与 PubAck 分别指向两份物理记录，`grant` 停用后重新启用 | 只有一次兑换成功，异序号不能互证，旧授权不复活 |
| SubCursor | `cumulative` 先确认位置 2，`receipt` 位置 1 超时或 ACL 失效后重领再交旧回执 | 首位未确认时不推进，旧回执不生效 |
| ScriptBreaker | `open` 第五次失败后启动新批，`probe` 半开后两槽同时尝试探测 | 拒绝新批，半开只有一个探测者 |
| ScriptPipeline | `drain` 子进程写完第二条后在第三条退出，`reuse` 提前结束后立即交还槽位，`kill` 硬超时仅依赖进程内中断 | 保留第二条，替换带未完成输入的进程，父进程执行强制终止 |

## 假设与未覆盖部分

- PG 提交视为原子动作。RuleDecision 的退出丢弃本地快照，生效后丢回包可按已提交键查证，未生效的超时与回滚等价。未模拟跨库恢复、SQL 隔离级别、锁等待、真实消息保留或业务容量。
- CatalogFence 抽取新增绑定的切换边界，省略预编译内容、多次变更和历史段回收。WaitProof 折叠已验证的身份、时刻与摘要，不展开原始摘要计算、日期算法、跨窗口计数和所有采样间隔。CronHistory 不验证时区、日历表达式与分区截断。ActionJoin 限于两条已选分支的汇合。
- SinkDelivery 把保留原写入结果的权威查询抽象为一次成功取证，无法取得时允许停留在待核对状态。未覆盖目标支持去重的重发、逐协议确认、跨组迁移与在途字节撤回。SubEvidence 抽取强复核时刻，SubCursor 省略票据字节、网络拥塞、延租计时和多组相互独立性。
- ScriptBreaker 只跟踪资源类连续失败，省略普通失败、滚动比例及容量淘汰。ScriptPipeline 用有序前缀表示结果，换进程时把失败位置计入已归因前缀，省略编译、CPU 用时和内存计量。
- 只对持续可执行的对账步骤和父进程强制终止动作施加弱公平性。对账不可用可反复发生或永久持续，追齐只在持续可用条件下成立。其余协议不假设新请求、网络恢复、对端确认或人工核对一定到来。
