# P2 上行提交、离线防抖、指令与定时器验证附录

在仓库根目录执行 `make tla SPEC=command`。21 个正常配置通过，64 个指定反例均命中。保留集中清单中同版替换和下行去重的 4 条反例。另用 [TimerResend](TimerResend.tla) 核对 [ADR-0083](../../../adr/0083-timer-first-content.md) 的返回值，用 13 条路径核对 [ADR-0070](../../../adr/0070-matured-timer-replacement.md) 的补投与扫描，5 条路径核对 [ADR-0076](../../../adr/0076-timer-intent-receipts.md)（已否决）的回执期限。[ServiceOnce](ServiceOnce.tla) 与 [OperationDedup](OperationDedup.tla) 核对 [ADR-0085](../../../adr/0085-unknown-service-call-no-resend.md)（提议）。

## TLA+ 模型

| 模型 | 设计与范围 | TLC 不同状态数 | 始终应满足的性质 |
|---|---|---:|---|
| [ProcessorCommit](ProcessorCommit.tla) | [processor](../../processor.md) §6.4–6.5、§6.8、§7.2，[数据面](../../data-plane.md) §12.1–12.2。一个上行信封、两个派生事件，UPLINK 与 SCRIPT_RETRY 可并发重投 | 646 | `CompleteBeforeReply` 要求写去重窗口或应答时两个事件都已持久化。`DurableBeforeAck` 要求确认原信封前事件或转存已持久化，确认重试信封前须有全部事件 |
| [ProcessorGate](ProcessorGate.tla) | [processor](../../processor.md) §7.1–7.2，[数据面](../../data-plane.md) §16.1。EVENTS、SCRIPT_RETRY 两个熔断器，三个消费者各一项本地保留消息 | 200 | `AllReasons` 要求暂停的消费者恰好等于所有打开或半开的熔断器影响范围的并集 |
| [OfflineDebounce](OfflineDebounce.tla) | [processor](../../processor.md) §6.7，[数据面](../../data-plane.md) §5.2、§12.1。一台设备、两代会话，到期前、容差内及容差后 | 829 | `DisconnectCommitted` 要求登记路径确认前有记录、水位或降级 OFFLINE。`UseFireTime` 禁止用过晚的重连压掉到期断开。`EpochWins` 禁止旧离线事件覆盖新上线 |
| [TimerDispatch](TimerDispatch.tla) | [scheduler](../../scheduler.md) §2、§5.2–5.3、§6.3–6.5，[数据面](../../data-plane.md) §8.2。一个定时器身份、两个版本、至多两个不同的 fire_id、两任持有者，可保留各自校验过的一页 | 1554 | `NoRevival` 要求取消水位以内的登记不能复活。`DueRetained` 要求取消或更高版本覆盖时保留已到期事件。`AckMatches` 要求标记 fired 的 ID 已发布。`MaturedRetained` 要求每个已到期 ID 都有持久的投递依据。`OnlyReplacementFires` 禁止到期前被替换的 ID 发布 |
| [TimerDispatch 混跑](TimerDispatch.mixed.cfg) | 滚动升级期间，旧副本仍允许同版改内容，登记时机不受限制 | 2718 | `NoRevival`、`DueRetained` 和 `AckMatches`。`MaturedRetained` 与 `OnlyReplacementFires` 在全部副本升级后才成立 |
| [TimerDispatch 到期前同版替换对照](TimerDispatch.before-due.cfg) | ADR-0083 之前的行为，仅限调用方在旧 ID 到期前提交同版本不同内容的登记。升版、取消和故障交错不受此限制 | 1686 | 同上五条。本对照中同版本替换的旧 ID 未投递，每个已到期 ID 均有持久证据 |
| [TimerResend](TimerResend.tla) | [command](../../command.md) §6.2、[scheduler](../../scheduler.md) §5.3。一台设备、一代会话，队首键与指令键各一条定时器，离线时的指令 A 与新入队的指令 C | 94 | `Covered` 要求 C 复核会话之后仍在队列时一定有触发点。`NoBypass` 禁止队首定时器到期前改用指令键，否则 C 会先于 A 写出 |
| [TimerReplacement](TimerReplacement.tla) | 一个旧 ID、一次替换（升版或按意图改内容）、两任持有者。分开取锁、裁决、提交与发布，可回滚、换主和丢页 | 288 | `MaturedRetained` 检查被替换的已到期 ID 有持久依据。仅对裁决早于到期的替换，`EarlySuppressed` 要求旧 ID 不发布 |
| [TimerRetry](TimerRetry.tla) | 同键同版的两条已到期意图和一次重试，同批或分批 | 11 | `IntentOnce` 检查每个提交意图只分配一个 ID。`ReplacedRetained` 要求所有被替换的已到期 ID 均留在 outbox |
| [IntentExpiry](IntentExpiry.tla) | 单个意图可反复抵达、跨界等锁、回滚和清理。按 UUIDv7 相对小时 −2 到 49 推进 | 35931 | `Fresh` 要求锁内决定在受理窗内。`AtMostOnce` 禁止已提交意图复活。`Retained` 检查首次裁决后至少保留 24 小时 |
| [TimerScan](TimerScan.tla) | 一位扫描者、一位写者，稳定到期的 A 与可变的同页候选 B | 32 | `SafeWatermark` 要求失效候选、未发布或扫描失败时不把水位推进到页末 |
| [CommandLifecycle](CommandLifecycle.tla) | [command](../../command.md) §6.3–6.5、§7，[数据面](../../data-plane.md) §5.7、§12.1。单条指令，四种初态分别为同步、异步、自定义 QoS 0 和 QoS 1 | 336 | `FirstTerminalWins` 固定先提交的终态。`LocalFeedback` 拒绝模拟、其他租户或其他设备的回执。`AtomicHistory` 核对修订号、outbox 版本集合及异步终态取消意图 |
| [CommandQueue](CommandQueue.tla) | [command](../../command.md) §6.2、§6.7。一个槽、一条持续排队且满足补登记条件的指令、两轮重建 | 576 | `CurrentGeneration` 禁止旧重建任务把失效槽置为 ready。`UnreadySchedules` 要求未就绪槽收到 ONLINE 时仍登记补发 |
| [CommandRetry](CommandRetry.tla) | [command](../../command.md) §5.5–5.6、§6.2，[数据面](../../data-plane.md) §5.5、§12.2。一条有 ID 的异步指令，两次占用，每次最多两个下行请求 | 328 | `CurrentAttempt` 校验 retry 版本和非 WRITTEN 结果的租约。`UncertainRetained` 要求可能执行过且仍排队时保留未知标记。`OnceAtDevice` 依赖设备保留记录、重复请求在同一窗口内到达、入队后不跨界 |
| [DownlinkWindow](DownlinkWindow.tla) | [command](../../command.md) §5.5、[connector](../../connector.md) §6.11、[设备 SDK](../../device-sdk.md) §6.4。一次已执行但回执及应答丢失的下行，一次 MQTT 3.1.1 补发 | 16 | `TimelyAdmission` 限制平台开始准入的时刻。`PresentSuppresses` 要求设备已经有记录时抑制重做 |
| [DownlinkWindow 保留记录场景](DownlinkWindow.retained.cfg) | 在上一模型中禁止容量淘汰与入队后跨窗口 | 7 | `OneExecution` 要求处理函数只执行一次。放开任一前提均有反例 |
| [ServiceOnce](ServiceOnce.tla) | [ADR-0085](../../../adr/0085-unknown-service-call-no-resend.md)（提议），[command](../../command.md) §5.5–5.6、§6.1–6.2、§6.5。一条异步服务调用，两个可反复占用它的副本，含停顿、崩溃、回执丢失和旧版副本 | 210 | `WrittenOnce` 要求至多写入设备连接一次。`UncertainRetained` 要求可能写出过时保留未知标记。`OnlyUncertainFails` 禁止把确定未写出的指令判为结果未知。`Settles` 要求结果未知的指令最终得出结论 |
| [OperationDedup](OperationDedup.tla) | ADR-0085 的方案比较。一次不可重复的操作，首次结果未知，平台可能补发一次，调用方可能重新创建指令。设备可能丢失记录、容量不足、时钟不准或未升级 | 8 | `AtMostOnce` 限制设备执行次数。`NeverRefused` 要求不因去重容量拒绝从未执行过的操作 |
| OperationDedup 条件场景 | [只靠设备判重](OperationDedup.device.cfg)、[业务标识与持久判重齐备](OperationDedup.keyed.cfg)、[只靠截止时刻](OperationDedup.expire.cfg)，仅在配置首行所列条件下成立 | 44、132、20 | `AtMostOnce` |

### 活性与故障边界

- `IntentExpiry` 的 `Purged` 要求时间到达第 49 小时且持续可用的清理最终执行时，回执最终释放。先占位与最后结算同事务，模型未覆盖批量锁序、主库回拨、提交丢失、时钟精度或调用方新建了意图的情况。

- `DeadlineTerminates` 在终结扫描和 PG 持续可用后，要求已经到期的指令最终进入终态。允许到期消息一直丢失。只对持续可执行的扫描更新施加弱公平。
- `RepairProgress` 在标记持续正常且可核对时，队列成员会反复可见。成员稳定存在后，补发触发点也会反复可见。只对持续可执行的周期核对施加弱公平，允许重复丢键或定时器进入 DLQ。
- `ReleaseHeld` 要求某消费者不再暂停后最终释放本地保留项。只对恢复后的保留项处理施加弱公平，不假定探测必然成功。探测退避只表示为一次到期，连续三次成功后关闭。
- `TimerReplacement` 的 `SupplementDelivered` 要求依赖持续可用后，裁决时已到期且被替换的旧 ID 最终发布。只有能持续执行的 relay 动作受弱公平约束。允许依赖反复中断。
- `TimerScan` 的 `ScanProgress` 检查稳定到期的 A 最终发布。前提是锁反复释放，依赖与预算最终持续满足，排队、读取和发布在持续可执行时受弱公平约束。正向配置用排队后无插队表示已排到队首的读者，未证明 PG 实际无饥饿。没有要求同页 B 停止变化。未覆盖多页游标、已投后的标记和换主。
- `ServiceOnce` 的 `Settles` 只假定时间会前进、终结动作持续可用，不假定占用者恢复或设备应答。`WF_vars(Settle)` 在实现中有两处依据。CREATED 的指令由[终结扫描](../../../../services/command/internal/biz/finalize.go)的 `SweepCreated` 领取。QUEUED 的指令由 `retry` 定时器终结，没有登记过或已丢失时，由[周期核对](../../../../services/command/internal/biz/rebuild.go)的 `repairTrigger` 在期满后补登记，不要求设备在线。两处最后都经 `acquire` 置为 FAILED。
- 其余模型检查安全性。登记、取消、复核与终态更新以单个 PG 事务为原子动作，事务失败为停顿，提交后丢回复可由重投覆盖。发布超时分别允许已经持久化和未持久化。页或处理上下文丢失保留 PG、流内记录和去重窗口，另有丢失窗口的动作。没有假定 NATS、数据库或服务最终恢复。

### 未覆盖部分

- 本组仅处理 P2 的提交与状态转换。固定消息语义、目标和租户，接入接管与 SDK 文件恢复另见 [SessionEpoch](../access/SessionEpoch.tla) 和 [SDKDedup](../access/SDKDedup.tla)。没有验证脚本计算、MQTT 编解码、批内分组、P3 上行凭证和规则授权。
- 已确认的派生事件按 mid 表示为集合，重复发布保留同一逻辑结果。没有检查窗口外物理重复行、设备以新 mid 重发、真实去重分桶和流容量。防抖允许重连后又离线、读会话失败等已知路径多记一条旧离线日志。会话读取与决定合并为一个动作，未量化时钟漂移。
- `TimerDispatch` 将同版本再次登记、拒绝、回滚归入停顿，它们都不改变持久状态。返回值是否足够由 `TimerResend` 检查，其中省略补发分页、限速和进程退出。`TimerResend` 只覆盖直接登记成功的情形，没有检查两处已知边界：改由意图表补登记队首键时不会换键，以及队首已到期但投递停顿时 C 可能先于 A 写出（[command](../../command.md) §6.1）。模型忽略近端索引、配额估计、分片均衡的计数和 24 小时后的水位清理。用换主和旧页继续执行覆盖租约交错，未证明 20 秒接管与时延目标。
- 指令模型将重复消费表示成可反复选择同一回执和定时器，迟到反馈与发送状态独立交错。未跟踪同步调用方通知、广播、属性覆盖、队列容量与淘汰、数字 ID 复用、命令审计或设备自定义报文。重建模型的槽丢失与重新竞争最多有两轮实际重建，代标记完好时允许不限次数的周期核对，未证明所有失效槽最终就绪。
- `CommandRetry` 把平台准入与设备收到合并为一步，设备正确按同一 ID 去重。到期动作可在占用与请求之间发生。`DownlinkWindow` 拆开这两步，记录平台与设备截止时刻的先后，省略精确秒数、协议重传和队列容量。未实测生产流量、PostgreSQL、NATS、Valkey 或设备。
- `ServiceOnce` 以写入设备连接为一次，依赖接入节点的回执能区分确定未写出，以及已提交的 PostgreSQL 事务不丢失。省略队列容量、取消、有效期和脚本编码。`OperationDedup` 直接采用 `ServiceOnce` 的结论，省略应答内容、同一标识携带不同参数，以及执行与落盘之间掉电，后者见 [SDKDedup](../access/SDKDedup.tla) 和 [BusinessSequence](../access/BusinessSequence.tla)。

## 现行设计的不符合项与边界

下行去重的两条设置 `Fault = "none"`，描述补发时的边界，服务调用已不再补发。同版本替换的两条设置 `Fault = "sameVersion"`，是 [ADR-0083](../../../adr/0083-timer-first-content.md) 之前的行为。四个配置在单工作线程下逐一运行 TLC 均以退出码 12 命中所列不变量。可以在仓库根目录执行以下命令查看原始轨迹，将 `scenario` 换成对应配置文件名去掉末尾的 `.cfg` 即可。

```bash
(
  set -eu
  scenario=TimerDispatch.matured.violation
  directory=docs/design/tla/command
  mkdir -p tmp
  run=$(mktemp -d "$PWD/tmp/command-tlc.XXXXXXXX")
  trap 'rm -r -- "$run"' EXIT
  java -XX:+UseParallelGC -XX:-UsePerfData -Djava.io.tmpdir="$run" \
    -cp .cache/tools/bin/tla2tools.jar tlc2.TLC -workers 1 -metadir "$run" \
    -config "$directory/$scenario.cfg" "$directory/${scenario%%.*}.tla"
)
```

### 定时器同版本替换的两条承诺冲突

**处理结果**　[ADR-0083](../../../adr/0083-timer-first-content.md) 取消同版本改内容。同一版本以首次登记为准，未到期返回原 ID，已到期拒绝，默认配置因此同时满足两条性质。可达状态中有 64 个同时满足 `replaced = {1}`、`matured = {2}`、`durable = {2}`，即到期前升版后旧 ID 没有发布、新 ID 正常投递，性质不是空转。返回值的选择由 [TimerResend](TimerResend.tla) 核对，两种更简单的规则都有反例：

| 反例配置 | 规则 | 触发顺序 |
|---|---|---|
| [一律拒绝](TimerResend.always.violation.cfg) | 同版本再次登记总是返回 `SUPERSEDED` | 上线事件登记队首键，C 入队并复核，被拒后改用指令键，C 先于 A 写出 |
| [按内容判重](TimerResend.content.violation.cfg) | 标记之前内容相同就返回 `UNCHANGED` | 队首消息发布并处理完，标记之前 C 入队并复核，得到 `UNCHANGED`，没有触发点 |

以下说明原行为。[scheduler](../../scheduler.md) §2 G1 以每个已返回的 `fire_id` 验收，只有在计划到期前被取消或取代才可不投递。原契约又要求同版本不同内容的替换只由新 ID 投递。若替换发生在原定时器已到期但尚未标记 fired 期间，两个要求无法同时满足。以下两条轨迹使用同一身份、同一版本，改变到期时间或载荷。

1. [旧 ID 的投递依据消失](TimerDispatch.matured.violation.cfg)，违反 `MaturedRetained`。先执行 `Register(1)`，已返回 ID 1。执行 `Expire` 后暂停扫描，此时 ID 1 已到期。在读取旧页之前再次 `Register(1)`，得到新 ID 2。此时 `matured = {1}`，页为空，PG 只剩 ID 2，TIMERS 和 outbox 都没有 ID 1。后续恢复扫描和 relay 已没有途径投递 ID 1。无需崩溃或网络故障就能违反 G1。
2. [旧页在替换后仍能发布](TimerDispatch.replacement.violation.cfg)，违反 `OnlyReplacementFires`。先执行 `Register(1)`、`Expire`、`Read(1)`，副本已校验租约。再次 `Register(1)` 生成 ID 2，然后旧页执行 `Publish(1)`，此时 `replaced = {1}` 且 `durable = {1}`。旧页按 ID 标记失败，保留了新行，却无法撤回已发布的 ID 1。ID 2 到期后仍能正常投递，两条消息的去重键不同。

[ScheduleTimers](../../../../services/scheduler/internal/biz/decide.go) 不再接受同版替换。未启用的[新入口](../../../../services/scheduler/internal/biz/intent.go)以回执保护[锁内裁决](../../../../services/scheduler/internal/biz/register.go)。共用的[扫描](../../../../services/scheduler/internal/data/due.go)按原候选分页、加共享锁逐项复核，提交后才[发布和条件标记](../../../../services/scheduler/internal/biz/dispatch.go)。观测到两个 ID 不能直接推断下游重复执行，仍要核实各消费方的业务状态复核。

到期前替换对照使用 `BeforeDueSpec`。只排除旧 ID 已到期时同版本改内容的输入，两条失败性质的表达式原样检查。用 TLC 的 `-dump` 复核可达状态，其中 166 个同时满足 `replaced = {1}`、`matured = {2}`、`durable = {2}`，说明同版本替换后新 ID 确实能到期并发布。另有 52 个状态中新版本 2 为 pending，`matured = {1}` 且 `outbox = {1}`，覆盖旧 ID 到期后升版补投。

**取舍与故障场景。** [ADR-0070](../../../adr/0070-matured-timer-replacement.md) 保留 G1 逐 ID 验收，并允许已到期、未结束的旧 ID 在被替换后发布。同版替换时，原来的 `OnlyReplacementFires` 在这个区间与 G1 不相容，保留原反例。新模型以成功事务锁内取时决定早晚。旧页先读到时，允许它与同一 ID 的 outbox 消息重合。发布后丢确认等价于 `Publish` 后 `Discard`，发布未生效等价于直接 `Discard`。替换事务中途退出可 `Abort`，提交后丢响应不撤销 `Commit`。模型只投影旧 ID，不检查同批多次改内容、重试形成的新 ID、实际 SQL 锁与业务副作用。

| 反例配置 | 故障顺序 | 实现验收 |
|---|---|---|
| [旧版写入](TimerReplacement.writer.violation.cfg) | 加锁、到期、裁决，同版替换未补投 | 断开发布者后检查旧 ID 的 outbox。插入失败应整组回滚，提交回执丢失应保留补投证据 |
| [旧版读页](TimerReplacement.reader.violation.cfg) | 到期前裁决，事务跨过到期点，无锁读页，提交后旧页发布 | 持有登记锁时扫描须等待。分别提交和回滚，前者旧 ID 不发，后者可继续扫描 |
| [主库时钟回拨](TimerReplacement.clock.violation.cfg) | 读取已到期页，主库取时回拨，裁决变为到期前 | 主库切换也须核验时钟前提。无此条件时不能保证到期前替换的旧 ID 不发布 |
| [停止转发](TimerReplacement.relay.violation.cfg) | 写入补投意图，依赖已恢复但 relay 不处理 | 恢复转发后检查原 ID 到达 TIMERS。让旧页在换主后发布，确认不能标记新 ID |

**登记重试阻断。** 以下只涉及未启用的新入口和原行为，`ScheduleTimers` 已按 ADR-0083 直接判重。同一版本的 A、B 都已到期且内容不同，每个租户组原子提交，扫描暂未开始。提交 `[A, B]` 后丢回复或另一租户失败，重试原批。[原行为](TimerRetry.current.violation.cfg)重复分配 ID。[只加补投](TimerRetry.batch.violation.cfg)时，第一批保存 A1 的 outbox 与待投 B1，第二批再补投 B1、A2 并留下 B2。[分开提交](TimerRetry.split.violation.cfg)时，A、B 先后提交，迟到的 A 重试也能覆盖 B。禁止同批重复身份不够。

[正向配置](TimerRetry.cfg)要求重试沿用原意图，回执与定时器、outbox 同事务提交，并覆盖全部允许重投的时段。[过早清除回执](TimerRetry.expiry.violation.cfg)会再次分配 ID，[只记录回执不补投](TimerRetry.outbox.violation.cfg)会丢失旧 ID。旧请求缺少稳定意图标识。见[新入口实测](../../../../services/scheduler/server/intent_integration_test.go)与[回执事务](../../../../services/scheduler/internal/data/receipt_integration_test.go)。模型未模拟标识分配、实际回执存储、返回码和配额。

**到期扫描阻断。** 同内容或低版本登记不改变到期行，仍会短暂持锁。[遇锁即跳过](TimerScan.skip.violation.cfg)或[后来的写者不断插队](TimerScan.barge.violation.cfg)均能使消息一直未发布。[一项变化丢弃整页](TimerScan.discard.violation.cfg)时，反复替换 B 就能饿死 A。[读失败当空页](TimerScan.advance.violation.cfg)则提前推进水位。验收应让重登与读页竞争，单独改变同页 B，核对 A 和后续页照常投递，失效项下一轮重查。锁超时须保留原水位和近端索引，放锁后从头重扫。

### 下行去重承诺依赖设备保留记录与实际到达时间

**处理结果**　服务调用的写出结果未知后不再重发，以下两条轨迹对它不再出现，见[下一节](#服务调用结果未知后不再重发)。属性设置和属性获取仍会补发，重复执行的结果相同。自定义下行按接口说明为至少一次。

以下说明补发依赖设备去重时的边界。[ADR-0041](../../../adr/0041-state-conditional-update-idempotency.md) 的第一类消费者依赖设备十分钟去重，[command](../../command.md) §5.5 将补发的截止限制到首次不确定尝试加十分钟。[设备 SDK](../../device-sdk.md) §6.4 写明容量淘汰及内存模式重启会丢失记录。反例从一条有效期超过十分钟的异步指令开始，第一次已在设备执行，平台未收到 WRITTEN、DELIVERY 或业务应答，随后补发。端到端的无条件保证不成立。

1. [跨窗口到达](DownlinkWindow.delay.violation.cfg)，违反 `OneExecution`。例取首次不确定尝试在 0 秒，设备在 0.1 秒处理。补发于 599.9 秒通过 `Admit` 进入写队列，平台检查尚未到 600 秒。两次 `Tick` 分别跨过 600 秒和设备记录到期的 600.1 秒。若写队列或传输延迟至 600.2 秒才 `Receive`，设备查不到首次记录，执行计数从 1 升到 2。这条轨迹没有容量淘汰，平台也没有在截止后新发请求。它超出设备的十分钟承诺，体现了平台准入与设备处理之间的边界。
2. [去重容量淘汰](DownlinkWindow.eviction.violation.cfg)，也违反 `OneExecution`。补发通过 `Admit` 后仍在同一窗口，`CapacityPressure` 代表其他已完成记录使条数或字节数超限，最早的该条记录被淘汰。执行 `Receive` 时没有缓存，计数升到 2。可用一条记录的缓存先完成 A，再完成 B，窗口内重送 A 检查回调次数。默认上限为 4096 条或 4 MiB，达到该条件同样适用。这里存在 SDK 目标和已说明例外间的范围差异。

源码证据包括 [command.send](../../../../services/command/internal/biz/dispatch.go) 设定截止，[connector.Deliver](../../../../services/connector/internal/biz/downlink/delivery.go) 在准入前检查，[peer.Deliver](../../../../services/connector/internal/service/mqtt/engine/downlink.go) 入队即可返回 WRITTEN，[WriteLoop](../../../../third_party/mochi-mqtt/clients.go) 异步写出，[Cache.Begin 和 Complete](../../../../sdk/device-go/dedup/store.go) 在设备侧检查期限和容量。MQTT 3.1.1 不携带 MQTT 5 的过期属性。对非幂等设备操作可能造成重复执行。以上属于模型复现和代码路径核对，未测量实际连接延迟或触发比例。

**验收与实际保证。** 平台在发送与处理入口判定截止，设备侧从首次记录起算，在每次查重时判断记录是否仍有效。各类指令的保证见 [command G2](../../command.md#2-目标) 与 [SDK G3](../../device-sdk.md#2-目标)。[SDK 单测](../../../../sdk/device-go/dedup/store_test.go) 的 `TestMemoryStates` 已覆盖淘汰和过期后重新取得执行权，`TestJournalRestart` 核对文件恢复。文件模式不能抵消容量或到期。调用方重新创建不可重复的操作时，只有设备按业务键持久去重、覆盖全部可能重投时间且能从执行与记账之间的崩溃恢复，才能依赖业务效果至多一次。[P3 规则控制](../../p3-integration.md)的动作不分方法，结果未知后都停止重发，危险目标还要提供去重证据。

### 服务调用结果未知后不再重发

[ADR-0085](../../../adr/0085-unknown-service-call-no-resend.md) 提议服务调用只在确定未写出时重试。`ServiceOnce` 按 command 的占用与标记核对：占用事务先写 `unconfirmed_at`，再发出请求，只有确定未写出才清除。标记存在时任何触发来源都不能再次占用，因此一条指令至多写出一次，与设备的去重记录无关。

`OperationDedup` 比较各项能力单独和组合使用的结果。首次报文仍在途，平台补发与调用方重新创建都可能发生。

| 反例配置 | 触发顺序 | 说明 |
|---|---|---|
| [时钟落后](OperationDedup.expire-clock.violation.cfg)、[淘汰](OperationDedup.expire-evict.violation.cfg)、[重启](OperationDedup.expire-restart.violation.cfg) | 首次执行后补发，设备的时钟落后，或在截止前丢失记录 | 只靠截止时刻不够 |
| [未持久化](OperationDedup.device-volatile.violation.cfg)、[保留期不足](OperationDedup.device-window.violation.cfg)、[容量淘汰](OperationDedup.device-evict.violation.cfg) | 首次执行后记录丢失，补发到达 | 设备侧三项能力缺一不可 |
| [设备未升级](OperationDedup.device-legacy.violation.cfg) | 旧设备忽略新字段，重启后收到补发 | 混跑时设备侧能力不起作用 |
| [容量满时拒绝](OperationDedup.device-refuse.violation.cfg) | 其他操作占满容量，目标操作首次到达即得到 429 | 不淘汰记录的代价是拒绝新操作 |
| [重新创建](OperationDedup.reissue.violation.cfg)、[只按 id 判重](OperationDedup.reissue-id.violation.cfg)、[业务标识未持久化](OperationDedup.reissue-volatile.violation.cfg) | 调用方在结果未知时创建第二条指令 | 平台停止重发管不到，须由设备按业务操作号持久判重 |

`ServiceOnce` 的[混跑配置](ServiceOnce.mixed.violation.cfg)说明旧版 command 仍会补发，全部副本升级后才有保证。默认配置的可达状态中，结果未知并终结的有 76 个，其中 46 个从未写出、30 个写出过一次，调用方无法区分这两种情形。

属性设置、属性获取和自定义下行不在上述范围内，仍按 [DownlinkWindow](DownlinkWindow.tla) 与 [CommandRetry](CommandRetry.tla) 描述的方式补发。

## 去掉保护的回归场景

下表只列人为改变逻辑得到的反例。单元格中的配置短名对应同一模块的 `<模块>.<短名>.violation.cfg`。

| 模块 | 配置与触发顺序 | 应保留的检查 |
|---|---|---|
| ProcessorCommit | `partial` 只确认第一个派生事件就写窗口。`transfer` 转存未生效便 ack 上行 | 两个事件完整后才能应答，转存失败可重投 |
| ProcessorGate | `resume` 两个流都熔断，只恢复一个。`wake` 消息被保留后恢复全部依赖，停止唤醒 | 共用的 UPLINK 仍应暂停，最后一个原因移除后必须能再处理 |
| OfflineDebounce | `ack` 登记未生效就确认。`fire` 容差外重连后才收到断开。`epoch` 先合并新上线再收到旧断开 | 降级需发布 OFFLINE，晚重连不吞掉旧日志，设备状态仍是新上线 |
| TimerDispatch | `watermark` 取消先到不留水位。`outbox` 到期后取消不补投。`mark` 覆盖后按行 ID 标记旧页 | 迟到登记被拒，保留原 ID 的补投递，旧页不能结束新行 |
| IntentExpiry | `arrival` 用到达时间裁决。`early` 未过受理窗即清除。`replay` 放行过期重试。`short` 裁决后不足 24 小时即清除。`stuck` 永不清理 | 锁内准入、至多一次生效、保留期和最终释放 |
| CommandLifecycle | `timeout` 超时后应答覆盖终态。`ownership` 非本设备反馈写入。`event` 状态提交后中断未写事件。`timer` 只等可能丢失的定时器 | 超时只补记，校验归属，事件同事务，到期后由终结扫描兜底 |
| CommandQueue | `mark` 旧轮检查后丢槽仍写 ready。`online` 标记丢失时仍信空队列。`periodic` 标记完好但局部丢失后不再核对 | 按重建 ID 条件写入，未就绪也登记补发，正常槽仍有修复路径 |
| CommandRetry | `version` 已推进版本却接受旧 retry。`lease` 新副本占用后旧结果清租约。`unknown` 首次实际写出但超时，第二次未写出就清标记。`late` 越过窗口再次下行 | 版本与租约都匹配，保留首次未知证据，截止后不再写出 |
| DownlinkWindow | `admission` 平台截止之后放行。`cache` 设备命中已完成记录仍重做 | 截止后拒绝准入，记录存在时复用既有结果 |
| ServiceOnce | `second` 超时后立即再发。`claim` 结果未知后再次占用。`mixed` 旧副本补发。`forget` 把超时当作未写出。`clear` 确定未写出后不清标记。`stuck` 停止补发后没有安排终结 | 只有确定未写出才重试，标记在写出前提交，截止后一定终结 |
