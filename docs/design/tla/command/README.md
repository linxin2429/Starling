# P2 上行提交、离线防抖、指令与定时器验证附录

在仓库根目录执行 `make tla SPEC=command`。10 个正常配置通过，27 个指定反例均命中。其中 4 个使用现行逻辑，分别涉及定时器同版本替换与下行去重，详见下文。检查命令成功包括确认这些反例仍能重现。

## TLA+ 模型

| 模型 | 设计与范围 | TLC 不同状态数 | 始终应满足的性质 |
|---|---|---:|---|
| [ProcessorCommit](ProcessorCommit.tla) | [processor](../../processor.md) §6.4–6.5、§6.8、§7.2，[数据面](../../data-plane.md) §12.1–12.2。一个上行信封、两个派生事件，UPLINK 与 SCRIPT_RETRY 可并发重投 | 646 | `CompleteBeforeReply` 要求写去重窗口或应答时两个事件都已持久化。`DurableBeforeAck` 要求确认原信封前事件或转存已持久化，确认重试信封前须有全部事件 |
| [ProcessorGate](ProcessorGate.tla) | [processor](../../processor.md) §7.1–7.2，[数据面](../../data-plane.md) §16.1。EVENTS、SCRIPT_RETRY 两个熔断器，三个消费者各一项本地保留消息 | 200 | `AllReasons` 要求暂停的消费者恰好等于所有打开或半开的熔断器影响范围的并集 |
| [OfflineDebounce](OfflineDebounce.tla) | [processor](../../processor.md) §6.7，[数据面](../../data-plane.md) §5.2、§12.1。一台设备、两代会话，到期前、容差内及容差后 | 829 | `DisconnectCommitted` 要求登记路径确认前有记录、水位或降级 OFFLINE。`UseFireTime` 禁止用过晚的重连压掉到期断开。`EpochWins` 禁止旧离线事件覆盖新上线 |
| [TimerDispatch](TimerDispatch.tla) | [scheduler](../../scheduler.md) §2、§5.2–5.3、§6.3–6.5，[数据面](../../data-plane.md) §8.2。一个定时器身份、两个版本、至多两个不同的 fire_id、两任持有者，可保留各自校验过的一页 | 2756 | `NoRevival` 要求取消水位以内的登记不能复活。`DueRetained` 要求取消或更高版本覆盖时保留已到期事件。`AckMatches` 要求标记 fired 的 ID 已发布。同版本替换另有两条失败的性质 |
| [TimerDispatch 到期前同版替换对照](TimerDispatch.before-due.cfg) | 仅限调用方在旧 ID 到期前提交同版本不同内容的登记。升版、取消和故障交错不受此限制 | 1724 | 同时检查上述三条和 `OnlyReplacementFires`、`MaturedRetained`。本对照中同版本替换的旧 ID 未投递，每个已到期 ID 均有持久证据 |
| [CommandLifecycle](CommandLifecycle.tla) | [command](../../command.md) §6.3–6.5、§7，[数据面](../../data-plane.md) §5.7、§12.1。单条指令，四种初态分别为同步、异步、自定义 QoS 0 和 QoS 1 | 336 | `FirstTerminalWins` 固定先提交的终态。`LocalFeedback` 拒绝模拟、其他租户或其他设备的回执。`AtomicHistory` 核对修订号、outbox 版本集合及异步终态取消意图 |
| [CommandQueue](CommandQueue.tla) | [command](../../command.md) §6.2、§6.7。一个槽、一条持续排队且满足补登记条件的指令、两轮重建 | 576 | `CurrentGeneration` 禁止旧重建任务把失效槽置为 ready。`UnreadySchedules` 要求未就绪槽收到 ONLINE 时仍登记补发 |
| [CommandRetry](CommandRetry.tla) | [command](../../command.md) §5.5–5.6、§6.2，[数据面](../../data-plane.md) §5.5、§12.2。一条有 ID 的异步指令，两次占用，每次最多两个下行请求 | 328 | `CurrentAttempt` 校验 retry 版本和非 WRITTEN 结果的租约。`UncertainRetained` 要求可能执行过且仍排队时保留未知标记。`OnceAtDevice` 依赖设备保留记录、重复请求在同一窗口内到达、入队后不跨界 |
| [DownlinkWindow](DownlinkWindow.tla) | [command](../../command.md) §5.5、[connector](../../connector.md) §6.11、[设备 SDK](../../device-sdk.md) §6.4。一次已执行但回执及应答丢失的下行，一次 MQTT 3.1.1 补发 | 16 | `TimelyAdmission` 限制平台开始准入的时刻。`PresentSuppresses` 要求设备已经有记录时抑制重做 |
| [DownlinkWindow 保留记录场景](DownlinkWindow.retained.cfg) | 在上一模型中禁止容量淘汰与入队后跨窗口 | 7 | `OneExecution` 要求处理函数只执行一次。放开任一前提均有反例 |

### 活性与故障边界

- `DeadlineTerminates` 在终结扫描和 PG 持续可用后，要求已经到期的指令最终进入终态。允许到期消息一直丢失。只对持续可执行的扫描更新施加弱公平。
- `RepairProgress` 在标记持续正常且可核对时，队列成员会反复可见。成员稳定存在后，补发触发点也会反复可见。只对持续可执行的周期核对施加弱公平，允许重复丢键或定时器进入 DLQ。
- `ReleaseHeld` 要求某消费者不再暂停后最终释放本地保留项。只对恢复后的保留项处理施加弱公平，不假定探测必然成功。探测退避只表示为一次到期，连续三次成功后关闭。
- 其余模型检查安全性。登记、取消、复核与终态更新以单个 PG 事务为原子动作，事务失败为停顿，提交后丢回复可由重投覆盖。发布超时分别允许已经持久化和未持久化。页或处理上下文丢失保留 PG、流内记录和去重窗口，另有丢失窗口的动作。没有假定 NATS、数据库或服务最终恢复。

### 未覆盖部分

- 本组仅处理 P2 的提交与状态转换。固定消息语义、目标和租户，接入接管与 SDK 文件恢复另见 [SessionEpoch](../access/SessionEpoch.tla) 和 [SDKDedup](../access/SDKDedup.tla)。没有验证脚本计算、MQTT 编解码、批内分组、P3 上行凭证和规则授权。
- 已确认的派生事件按 mid 表示为集合，重复发布保留同一逻辑结果。没有检查窗口外物理重复行、设备以新 mid 重发、真实去重分桶和流容量。防抖允许重连后又离线、读会话失败等已知路径多记一条旧离线日志。会话读取与决定合并为一个动作，未量化时钟漂移。
- 定时器保留期内，未结束的同版本不同内容登记分配新 ID。同内容重复登记、拒绝、回滚归入停顿。模型忽略近端索引、配额估计、分片均衡的计数和 24 小时后的水位清理。用换主和旧页继续执行覆盖租约交错，未证明 20 秒接管与时延目标。
- 指令模型将重复消费表示成可反复选择同一回执和定时器，迟到反馈与发送状态独立交错。未跟踪同步调用方通知、广播、属性覆盖、队列容量与淘汰、数字 ID 复用、命令审计或设备自定义报文。重建模型的槽丢失与重新竞争最多有两轮实际重建，代标记完好时允许不限次数的周期核对，未证明所有失效槽最终就绪。
- `CommandRetry` 把平台准入与设备收到合并为一步，设备正确按同一 ID 去重。到期动作可在占用与请求之间发生。`DownlinkWindow` 拆开这两步，记录平台与设备截止时刻的先后，省略精确秒数、协议重传和队列容量。未实测生产流量、PostgreSQL、NATS、Valkey 或设备。

## 现行设计的不符合项与边界

以下四个配置均设置 `Fault = "none"`。在单工作线程下逐一运行 TLC 均以退出码 12 命中所列不变量。可以在仓库根目录执行以下命令查看原始轨迹，将 `scenario` 换成对应配置文件名去掉末尾的 `.cfg` 即可。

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

[scheduler](../../scheduler.md) §2 G1 以每个已返回的 `fire_id` 验收，只有在计划到期前被取消或取代才可不投递。§5.3 与[数据面](../../data-plane.md) §8.2 又要求同版本不同内容的替换只由新 ID 投递。若替换发生在原定时器已到期但尚未标记 fired 期间，两个要求无法同时满足。以下两条轨迹使用同一身份、同一版本，改变到期时间或载荷。

1. [旧 ID 的投递依据消失](TimerDispatch.matured.violation.cfg)，违反 `MaturedRetained`。先执行 `Register(1)`，已返回 ID 1。执行 `Expire` 后暂停扫描，此时 ID 1 已到期。在读取旧页之前再次 `Register(1)`，得到新 ID 2。此时 `matured = {1}`，页为空，PG 只剩 ID 2，TIMERS 和 outbox 都没有 ID 1。后续恢复扫描和 relay 已没有途径投递 ID 1。无需崩溃或网络故障就能违反 G1。
2. [旧页在替换后仍能发布](TimerDispatch.replacement.violation.cfg)，违反 `OnlyReplacementFires`。先执行 `Register(1)`、`Expire`、`Read(1)`，副本已校验租约。再次 `Register(1)` 生成 ID 2，然后旧页执行 `Publish(1)`，此时 `replaced = {1}` 且 `durable = {1}`。旧页按 ID 标记失败，保留了新行，却无法撤回已发布的 ID 1。ID 2 到期后仍能正常投递，两条消息的去重键不同。

源码核对了 [Decide](../../../../services/scheduler/internal/biz/decide.go)、[Registrar.fold 和 apply](../../../../services/scheduler/internal/biz/register.go)、[Dispatcher.page 和 publish](../../../../services/scheduler/internal/biz/dispatch.go)、[MarkFired](../../../../services/scheduler/internal/data/due.go)。同版本替换不补投，扫描读页后到发布之间没有按当前行重新裁决，条件更新在发布后才执行。后续集中评审需要明确验收单位是业务版本还是逐个 ID，以及到期后可否同版本改内容。观测到两个 ID 不能直接推断下游重复执行，仍要核实各消费方的业务状态复核。

到期前替换对照使用 `BeforeDueSpec`。只排除旧 ID 已到期时同版本改内容的输入，两条失败性质的表达式原样检查。用 TLC 的 `-dump` 复核可达状态，其中 166 个同时满足 `replaced = {1}`、`matured = {2}`、`durable = {2}`，说明同版本替换后新 ID 确实能到期并发布。另有 52 个状态中新版本 2 为 pending，`matured = {1}` 且 `outbox = {1}`，覆盖旧 ID 到期后升版补投。现行契约没有该输入限制，仍需保留两条反例，不能据此断言一般情况下 G1 通过。

### 下行去重承诺依赖设备保留记录与实际到达时间

[ADR-0041](../../../adr/0041-state-conditional-update-idempotency.md) 的第一类消费者依赖设备十分钟去重，[command](../../command.md) §5.5 将下行截止限制到首次不确定尝试加十分钟。[设备 SDK](../../device-sdk.md) §2 G3 描述窗口内只执行一次，§6.4 明确了容量淘汰及内存模式重启会丢失记录。以下反例从一条有效期超过十分钟的异步服务调用开始，第一次已在设备执行，平台未收到 WRITTEN、DELIVERY 或业务应答，仍可补发。它们说明端到端的无条件保证不成立。

1. [跨窗口到达](DownlinkWindow.delay.violation.cfg)，违反 `OneExecution`。例取首次不确定尝试在 0 秒，设备在 0.1 秒处理。补发于 599.9 秒通过 `Admit` 进入写队列，平台检查尚未到 600 秒。两次 `Tick` 分别跨过 600 秒和设备记录到期的 600.1 秒。若写队列或传输延迟至 600.2 秒才 `Receive`，设备查不到首次记录，执行计数从 1 升到 2。这条轨迹没有容量淘汰，平台也没有在截止后新发请求。它超出设备的十分钟承诺，体现了平台准入与设备处理之间的边界。
2. [去重容量淘汰](DownlinkWindow.eviction.violation.cfg)，也违反 `OneExecution`。补发通过 `Admit` 后仍在同一窗口，`CapacityPressure` 代表其他已完成记录使条数或字节数超限，最早的该条记录被淘汰。执行 `Receive` 时没有缓存，计数升到 2。可用一条记录的缓存先完成 A，再完成 B，窗口内重送 A 检查回调次数。默认上限为 4096 条或 4 MiB，达到该条件同样适用。这里存在 SDK 目标和已说明例外间的范围差异。

源码证据包括 [command.send](../../../../services/command/internal/biz/dispatch.go) 设定截止，[connector.Deliver](../../../../services/connector/internal/biz/downlink/delivery.go) 在准入前检查，[peer.Deliver](../../../../services/connector/internal/service/mqtt/engine/downlink.go) 入队即可返回 WRITTEN，[WriteLoop](../../../../third_party/mochi-mqtt/clients.go) 异步写出，[Cache.Begin 和 Complete](../../../../sdk/device-go/dedup/store.go) 在设备侧检查期限和容量。MQTT 3.1.1 不携带 MQTT 5 的过期属性。对非幂等设备操作可能造成重复执行。以上属于模型复现和代码路径核对，未测量实际连接延迟或触发比例。

## 去掉保护的回归场景

下表只列人为改变逻辑得到的反例。单元格中的配置短名对应同一模块的 `<模块>.<短名>.violation.cfg`。

| 模块 | 配置与触发顺序 | 应保留的检查 |
|---|---|---|
| ProcessorCommit | `partial` 只确认第一个派生事件就写窗口。`transfer` 转存未生效便 ack 上行 | 两个事件完整后才能应答，转存失败可重投 |
| ProcessorGate | `resume` 两个流都熔断，只恢复一个。`wake` 消息被保留后恢复全部依赖，停止唤醒 | 共用的 UPLINK 仍应暂停，最后一个原因移除后必须能再处理 |
| OfflineDebounce | `ack` 登记未生效就确认。`fire` 容差外重连后才收到断开。`epoch` 先合并新上线再收到旧断开 | 降级需发布 OFFLINE，晚重连不吞掉旧日志，设备状态仍是新上线 |
| TimerDispatch | `watermark` 取消先到不留水位。`outbox` 到期后取消不补投。`mark` 覆盖后按行 ID 标记旧页 | 迟到登记被拒，保留原 ID 的补投递，旧页不能结束新行 |
| CommandLifecycle | `timeout` 超时后应答覆盖终态。`ownership` 非本设备反馈写入。`event` 状态提交后中断未写事件。`timer` 只等可能丢失的定时器 | 超时只补记，校验归属，事件同事务，到期后由终结扫描兜底 |
| CommandQueue | `mark` 旧轮检查后丢槽仍写 ready。`online` 标记丢失时仍信空队列。`periodic` 标记完好但局部丢失后不再核对 | 按重建 ID 条件写入，未就绪也登记补发，正常槽仍有修复路径 |
| CommandRetry | `version` 已推进版本却接受旧 retry。`lease` 新副本占用后旧结果清租约。`unknown` 首次实际写出但超时，第二次未写出就清标记。`late` 越过窗口再次下行 | 版本与租约都匹配，保留首次未知证据，截止后不再写出 |
| DownlinkWindow | `admission` 平台截止之后放行。`cache` 设备命中已完成记录仍重做 | 截止后拒绝准入，记录存在时复用既有结果 |
