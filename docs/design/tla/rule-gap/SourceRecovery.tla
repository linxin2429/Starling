-------------------------- MODULE SourceRecovery --------------------------
\* 规则设计 §10.5「流重建后的恢复」。代码位置：
\*   登记、巡检与截点 services/rule/internal/data/workflow/{sources,source_progress}.go
\*   恢复命令         services/rule/internal/data/workflow/recovery.go
\*   领取、保留与退出 services/rule/internal/service/workflow/{consumer,intake}.go
\* 一个流、一个持久消费者、两个副本、一个窗口。流至多重建 Max - 1 次，每一代至多 N 条消息，序号都从 1 开始。
\* 消息写成 <<代, 序号>>。登记行只存序号，认不出它属于哪一代，这正是要防的情况。
\* 副本按名字领取，流重建后仍会从新流领取。领取后业务处理立即完成，登记位置可能拖到任何时候，
\* 对应依赖故障期间留在本地并持续续期的投递。
\* 副本还可能因 NATS 地址配错，连到另一套有同名流的环境。登记因此封存，改正之后现有流与登记相同。
\* 那一套环境已有同名消费者时，副本可能先处理并登记一条，封存才完成，登记中因此混入不属于现有流的序号。
\* 其他服务往往用同一份配置，这段时间的上报会写到那一套环境，永远到不了现有流，记为第 0 代。
\* 副本有两种方式连过去：带着错误的地址重新启动（Misroute），或运行中断线后重连（Stray）。后一种没有清空内存，
\* 在那里领取的投递可能一直保留到连回来之后，它们也记为第 0 代。
\* 手册要求操作人先改正全部服务的地址，再重新启动全部副本，然后执行恢复。模型把它写成 Recover 的前提：没有副本还连在别处，
\* 并且（Manual）没有巡检过就连回来的副本已经重新启动。巡检过的由 Leave 保证，不依赖手册，所以两项保护各有反例。
\* 连到别处又连回来、其间没有任何副本巡检到，操作人就看不出需要先重新启动，见规则设计的剩余风险。登记没有封存的情况不在模型中。
\* 已经因为流重建而封存时，Manual 假定副本也已重新启动，比手册的要求更强。
\* 消息处理过以后不再影响结论，因此只保存还没有处理的。与保存全部已发布和已处理的消息再逐条比较等价，状态约为四分之一。
\* 省略：序号缺口的定位（telemetry-log/Settle）、窗口内容（WindowGap）、操作人核对摘要与审计。
\* 核对现有流与创建消费者写成一步。恰好在两次请求之间重建流的情况不在模型中。
EXTENDS Naturals
CONSTANTS
    N, Max,
    Tool,  \* 有恢复命令，否则像上一版本一样一直封存
    Cover, \* 恢复时把此前的全部上报记为缺口
    Same,  \* 流没有更换时："cover" 解除封存并同样记为缺口，"clear" 只解除封存，"refuse" 拒绝
    Trim,  \* 流没有更换时，舍弃超过现有流末尾的已登记位置
    Fence, \* 副本只向自己核对过的那一代登记
    Keep,  \* 副本核对过的代不再改变，否则每次巡检改为现有流的代
    Leave, \* 巡检看到的流与首次核对时不同，副本就退出，由编排重新启动
    Manual, \* 恢复之前，没有巡检就从别处连回来的副本已经重新启动
    Skip   \* 跨越缺口后不等旧截点

P == {"a", "b"}
VARIABLES
    inc, tail, group,     \* 现有流的代与末尾序号，持久消费者是否存在
    left,                 \* 已发布、还没有实际处理的消息。due、base、gap 也只保留其中的消息
    row, done, sealed,    \* 登记的代、已登记的序号、是否封存
    known, held,          \* 副本首次核对时现有流的代（0 表示还没有核对或不领取），副本保留的投递
    road,                 \* 副本连到哪里："home" 现有流，"away" 别处且还没有巡检，"seen" 在别处巡检过而没有退出，
                          \* "back" 没有巡检就连了回来
    st, cut, due,         \* 窗口结算，due 为结论必须包含的消息
    base,                 \* 窗口起点之前的消息
    gap, bound,           \* 缺口覆盖的消息，缺口的界限是否晚于窗口起点
    faults
vars == <<inc, tail, group, left, row, done, sealed, known, held, road, st, cut, due, base, gap, bound, faults>>
stream == <<inc, tail, group, left>>
book == <<row, done, sealed, gap, bound>>
window == <<st, cut, due, base>>

Init ==
    /\ inc = 1 /\ tail = 0 /\ group = FALSE /\ left = {} /\ row = 1 /\ done = {} /\ sealed = FALSE
    /\ known = [p \in P |-> 0] /\ held = [p \in P |-> {}]
    /\ road = [p \in P |-> "home"]
    /\ st = "wait" /\ cut = 0 /\ due = {} /\ base = {}
    /\ gap = {} /\ bound = FALSE /\ faults = 0

Publish ==
    /\ tail < N /\ tail' = tail + 1 /\ left' = left \cup {<<inc, tail + 1>>}
    /\ UNCHANGED <<inc, group, book, known, held, road, window, faults>>
Rebuild ==
    /\ inc < Max /\ inc' = inc + 1 /\ tail' = 0 /\ group' = FALSE
    /\ UNCHANGED <<left, book, known, held, road, window, faults>>

\* 核对现有流。登记的代不同就封存，此后不再接受登记。
Check == sealed' = (sealed \/ row # inc)
\* 启动时先核对现有流并记下它的代，之后才领取。拉取开关由同一消费者的全部流共用：还有其他流可以处理时，
\* 封存的流也会领取，但不能登记。全部封存时不领取，退避重试。
Start(p) ==
    /\ known[p] = 0 /\ Check
    /\ \E k \in {inc} \cup (IF sealed' THEN {0} ELSE {}) :
         known' = [known EXCEPT ![p] = k] /\ group' = (group \/ k # 0)
    /\ UNCHANGED <<inc, tail, left, row, done, gap, bound, held, road, window, faults>>
Exit(p) == known' = [known EXCEPT ![p] = 0] /\ held' = [held EXCEPT ![p] = {}] /\ road' = [road EXCEPT ![p] = "home"]
\* 每分钟巡检。连到的流与登记不同就封存，与自己首次核对时不同就退出。重新启动后记下当时连到的流，不会反复退出。
\* Keep 为假时每次都改记现在的流，也就不会发现不同。
Inspect(p) ==
    /\ known[p] # 0 /\ UNCHANGED <<stream, row, done, gap, bound, window, faults>>
    /\ LET now == IF road[p] \in {"away", "seen"} THEN 0 ELSE inc IN
       /\ sealed' = (sealed \/ row # now)
       /\ IF Leave /\ Keep /\ now # known[p] THEN Exit(p)
          ELSE /\ known' = (IF Keep \/ now = 0 THEN known ELSE [known EXCEPT ![p] = now])
               /\ road' = (IF road[p] = "away" THEN [road EXCEPT ![p] = "seen"] ELSE road)
               /\ UNCHANGED held
\* 未登记的消息留在流中。副本续期期间，代理不会投递给别人。
Take(p) ==
    /\ known[p] # 0 /\ group /\ road[p] \in {"home", "back"}
    /\ \E n \in 1..tail :
         LET m == <<inc, n>> IN
         /\ ~(row = inc /\ n \in done) /\ \A q \in P : m \notin held[q]
         /\ held' = [held EXCEPT ![p] = @ \cup {m}]
         /\ left' = left \ {m} /\ due' = due \ {m} /\ base' = base \ {m} /\ gap' = gap \ {m}
    /\ UNCHANGED <<inc, tail, group, row, done, sealed, bound, known, road, st, cut, faults>>
Record(p) ==
    /\ ~sealed /\ known[p] # 0 /\ (Fence => row = known[p])
    /\ \E m \in held[p] : done' = done \cup {m[2]} /\ held' = [held EXCEPT ![p] = @ \ {m}]
    /\ UNCHANGED <<stream, row, sealed, gap, bound, known, road, window, faults>>
\* 命令先查询现有流，再锁定登记，核对仍然封存并且摘要相同，合并为一步：查询之后流又重建时，等同于恢复之后立即重建，
\* 下一次核对再次封存。界限的时刻取在查询之后，此前发布的消息都早于它。
\* 流没有更换时保留已登记的位置，只舍弃超过现有流末尾的。它们来自另一套环境，留下来会把以后相同序号的上报当成已处理。
\* 末尾以内混入的序号不影响窗口：对应的消息都早于缺口界限，仍会由代理投递并处理。
Recover ==
    /\ Tool /\ sealed /\ (row = inc => Same # "refuse")
    /\ \A p \in P : road[p] \notin {"away", "seen"} /\ (Manual => road[p] # "back")
    /\ row' = inc /\ sealed' = FALSE
    /\ done' = (IF row # inc THEN {} ELSE IF Trim THEN done \cap 1..tail ELSE done)
    /\ LET cover == IF row = inc THEN Same = "cover" ELSE Cover IN
       gap' = (IF cover THEN left ELSE gap) /\ bound' = (bound \/ cover)
    /\ UNCHANGED <<stream, known, held, road, window, faults>>
Crash(p) ==
    /\ faults = 0 /\ faults' = 1 /\ known[p] # 0 /\ Exit(p)
    /\ UNCHANGED <<stream, book, window>>
\* 副本带着错误的地址重新启动。封存期间没有结算，混入的登记、写错地方的上报与封存合并为一步。
Misroute(p) ==
    /\ faults = 0 /\ faults' = 1 /\ ~sealed /\ sealed' = TRUE /\ left' \in {left, left \cup {<<0, 1>>}}
    /\ \E n \in 0..N : done' = (IF n = 0 THEN done ELSE done \cup {n})
    /\ Exit(p)
    /\ UNCHANGED <<inc, tail, group, row, gap, bound, window>>
\* 运行中的副本断线后连到别处，在那里领取了一条，还没有登记。封存可能由它自己写入，也可能由另一个连过去的副本写入，
\* 同样合并为一步。此前已经封存时，那里的序号登记不进来。
Stray(p) ==
    /\ faults = 0 /\ faults' = 1 /\ known[p] # 0 /\ sealed' = TRUE /\ left' \in {left, left \cup {<<0, 1>>}}
    /\ \E n \in 0..N : done' = (IF n = 0 \/ sealed THEN done ELSE done \cup {n})
    /\ \E n \in 1..N : held' = [held EXCEPT ![p] = @ \cup {<<0, n>>}]
    /\ road' = [road EXCEPT ![p] = "away"]
    /\ UNCHANGED <<inc, tail, group, row, gap, bound, known, window>>
\* 地址改正，副本没有重新启动就连了回来。
Return(p) ==
    /\ road[p] \in {"away", "seen"}
    /\ road' = [road EXCEPT ![p] = IF @ = "away" THEN "back" ELSE "home"]
    /\ UNCHANGED <<stream, book, known, held, window, faults>>
\* 操作人按手册重新启动。
Restart(p) ==
    /\ road[p] = "back" /\ Exit(p)
    /\ UNCHANGED <<stream, book, window, faults>>

\* 窗口到期时固定流尾，这一步同样先核对现有流。
Expire ==
    /\ st = "wait" /\ ~sealed /\ row = inc /\ st' = "cut" /\ cut' = tail /\ due' = left \ base
    /\ UNCHANGED <<stream, book, known, held, road, base, faults>>
Settle ==
    /\ st = "cut" /\ ~sealed
    /\ (1..cut \subseteq done) \/ (bound /\ Skip)
    \* 跨越缺口就重新计时，起点移到缺口之后，等待下一次到期。给出结论后只保留它包含的消息。
    /\ st' = (IF bound THEN "wait" ELSE "settled") /\ due' = (IF bound THEN {} ELSE due)
    /\ base' = (IF bound THEN base \cup gap ELSE {}) /\ cut' = 0 /\ gap' = {} /\ bound' = FALSE
    /\ UNCHANGED <<stream, row, done, sealed, known, held, road, faults>>

Next ==
    \/ Publish \/ Rebuild \/ Recover \/ Expire \/ Settle
    \/ \E p \in P : Start(p) \/ Inspect(p) \/ Take(p) \/ Record(p) \/ Crash(p) \/ Misroute(p)
                    \/ Stray(p) \/ Return(p) \/ Restart(p)
\* Return、Restart 与 Recover 的公平性表示操作人最终会改正地址、重新启动并执行恢复命令。重建、退出和新消息不保证发生。
Spec == Init /\ [][Next]_vars /\ WF_vars(Recover) /\ WF_vars(Expire) /\ WF_vars(Settle)
    /\ \A p \in P : WF_vars(Start(p)) /\ WF_vars(Inspect(p)) /\ WF_vars(Take(p)) /\ WF_vars(Record(p))
                    /\ WF_vars(Return(p)) /\ WF_vars(Restart(p))

\* 结算时，窗口起点之后、到期之前的消息都已实际处理。
Whole == st = "settled" => due = {}
\* 到期的窗口最终给出结论，不会卡在旧流的截点上。
Ends == <>(st = "settled")
\* 现有流的消息最终全部登记，恢复之后不再停滞。
Drains == <>[](row = inc /\ 1..tail \subseteq done)
=============================================================================
