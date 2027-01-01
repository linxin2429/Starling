-------------------------- MODULE SourceRecovery --------------------------
\* 规则设计 §10.5「流重建后的恢复」。代码位置：
\*   登记、巡检与截点 services/rule/internal/data/workflow/{sources,source_progress}.go
\*   恢复命令         services/rule/internal/data/workflow/recovery.go（待实现）
\*   领取、保留与退出 services/rule/internal/service/workflow/{consumer,intake}.go
\* 一个流、一个持久消费者、两个副本、一个窗口。流至多重建 Max - 1 次，每一代至多 N 条消息，序号都从 1 开始。
\* 消息写成 <<代, 序号>>。登记行只存序号，认不出它属于哪一代，这正是要防的情况。
\* 副本按名字领取，流重建后仍会从新流领取。领取后业务处理立即完成，登记位置可能拖到任何时候，
\* 对应依赖故障期间留在本地并持续续期的投递。
\* 副本还可能因 NATS 地址配错，连到另一套有同名流的环境。登记因此封存，改正之后现有流与登记相同。
\* 那一套环境已有同名消费者时，副本可能先处理并登记一条，封存才完成，登记中因此混入不属于现有流的序号。
\* 其他服务往往用同一份配置，这段时间的上报会写到那一套环境，永远到不了现有流，记为第 0 代。
\* 操作人先改正全部服务的地址，再执行恢复，这是手册的要求，不由模型证明。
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
    Leave, \* 登记已换代时副本退出，由编排重新启动
    Skip   \* 跨越缺口后不等旧截点

P == {"a", "b"}
VARIABLES
    inc, tail, group,     \* 现有流的代与末尾序号，持久消费者是否存在
    sent, handled,        \* 全部已发布的消息，实际处理过的消息
    row, done, sealed,    \* 登记的代、已登记的序号、是否封存
    known, held,          \* 副本核对过的代（0 表示还没有），副本保留的投递
    st, cut, due,         \* 窗口结算，due 为结论必须包含的消息
    base, seen,           \* 窗口起点之前的消息，窗口已越过的界限
    gap, bound,           \* 缺口覆盖的消息，缺口的界限，每次恢复都会推后
    faults
vars == <<inc, tail, group, sent, handled, row, done, sealed, known, held, st, cut, due, base, seen, gap, bound, faults>>
stream == <<inc, tail, group, sent>>
book == <<row, done, sealed, gap, bound>>
window == <<st, cut, due, base, seen>>

Init ==
    /\ inc = 1 /\ tail = 0 /\ group = FALSE /\ sent = {} /\ handled = {} /\ row = 1 /\ done = {} /\ sealed = FALSE
    /\ known = [p \in P |-> 0] /\ held = [p \in P |-> {}]
    /\ st = "wait" /\ cut = 0 /\ due = {} /\ base = {} /\ seen = 0
    /\ gap = {} /\ bound = 0 /\ faults = 0

Publish ==
    /\ tail < N /\ tail' = tail + 1 /\ sent' = sent \cup {<<inc, tail + 1>>}
    /\ UNCHANGED <<inc, group, handled, book, known, held, window, faults>>
Rebuild ==
    /\ inc < Max /\ inc' = inc + 1 /\ tail' = 0 /\ group' = FALSE
    /\ UNCHANGED <<sent, handled, book, known, held, window, faults>>

\* 核对现有流。登记的代不同就封存，此后不再接受登记。
Check == sealed' = (sealed \/ row # inc)
\* 启动时先核对，成功后才创建或绑定消费者。失败则退避重试。
Start(p) ==
    /\ known[p] = 0 /\ Check /\ known' = [known EXCEPT ![p] = IF sealed' THEN 0 ELSE row]
    /\ group' = (group \/ ~sealed')
    /\ UNCHANGED <<inc, tail, sent, handled, row, done, gap, bound, held, window, faults>>
\* 每分钟巡检。
Inspect(p) ==
    /\ known[p] # 0 /\ UNCHANGED <<stream, handled, row, done, gap, bound, window, faults>>
    /\ IF Leave /\ row # known[p]
       THEN known' = [known EXCEPT ![p] = 0] /\ held' = [held EXCEPT ![p] = {}] /\ UNCHANGED sealed
       ELSE Check /\ known' = (IF Keep THEN known ELSE [known EXCEPT ![p] = inc]) /\ UNCHANGED held
\* 未登记的消息留在流中。副本续期期间，代理不会投递给别人。
Take(p) ==
    /\ known[p] # 0 /\ group
    /\ \E n \in 1..tail :
         LET m == <<inc, n>> IN
         /\ ~(row = inc /\ n \in done) /\ \A q \in P : m \notin held[q]
         /\ held' = [held EXCEPT ![p] = @ \cup {m}] /\ handled' = handled \cup {m}
    /\ UNCHANGED <<stream, book, known, window, faults>>
Record(p) ==
    /\ ~sealed /\ known[p] # 0 /\ (Fence => row = known[p])
    /\ \E m \in held[p] : done' = done \cup {m[2]} /\ held' = [held EXCEPT ![p] = @ \ {m}]
    /\ UNCHANGED <<stream, handled, row, sealed, gap, bound, known, window, faults>>
\* 命令在一个事务内复核：登记仍然封存，现有流与操作人核对过的相同。此前发布的消息都早于登记的缺口时刻。
\* 流没有更换时保留已登记的位置，只舍弃超过现有流末尾的。它们来自另一套环境，留下来会把以后相同序号的上报当成已处理。
\* 末尾以内混入的序号不影响窗口：对应的消息都早于缺口界限，仍会由代理投递并处理。
Recover ==
    /\ Tool /\ sealed /\ (row = inc => Same # "refuse")
    /\ row' = inc /\ sealed' = FALSE
    /\ done' = (IF row # inc THEN {} ELSE IF Trim THEN done \cap 1..tail ELSE done)
    /\ LET cover == IF row = inc THEN Same = "cover" ELSE Cover IN
       gap' = (IF cover THEN sent ELSE gap) /\ bound' = (IF cover THEN bound + 1 ELSE bound)
    /\ UNCHANGED <<stream, handled, known, held, window, faults>>
Crash(p) ==
    /\ faults = 0 /\ faults' = 1 /\ known[p] # 0
    /\ known' = [known EXCEPT ![p] = 0] /\ held' = [held EXCEPT ![p] = {}]
    /\ UNCHANGED <<stream, handled, book, window>>
\* 副本带着错误的地址重新启动。封存期间没有结算，混入的登记、写错地方的上报与封存合并为一步。
Misroute(p) ==
    /\ faults = 0 /\ faults' = 1 /\ ~sealed /\ sealed' = TRUE /\ sent' \in {sent, sent \cup {<<0, 1>>}}
    /\ \E n \in 0..N : done' = (IF n = 0 THEN done ELSE done \cup {n})
    /\ known' = [known EXCEPT ![p] = 0] /\ held' = [held EXCEPT ![p] = {}]
    /\ UNCHANGED <<inc, tail, group, handled, row, gap, bound, window>>

\* 窗口到期时固定流尾，这一步同样先核对现有流。
Expire ==
    /\ st = "wait" /\ ~sealed /\ row = inc /\ st' = "cut" /\ cut' = tail /\ due' = sent \ base
    /\ UNCHANGED <<stream, handled, book, known, held, base, seen, faults>>
Settle ==
    /\ st = "cut" /\ ~sealed
    /\ LET lost == bound > seen
           ready == 1..cut \subseteq done IN
       /\ ready \/ (lost /\ Skip)
       \* 跨越缺口就重新计时，起点移到缺口之后，等待下一次到期。
       /\ st' = (IF lost THEN "wait" ELSE "settled") /\ base' = base \cup gap /\ seen' = bound
    /\ UNCHANGED <<stream, handled, book, known, held, cut, due, faults>>

Next ==
    \/ Publish \/ Rebuild \/ Recover \/ Expire \/ Settle
    \/ \E p \in P : Start(p) \/ Inspect(p) \/ Take(p) \/ Record(p) \/ Crash(p) \/ Misroute(p)
\* Recover 的公平性表示操作人最终会执行恢复命令。重建、退出和新消息不保证发生。
Spec == Init /\ [][Next]_vars /\ WF_vars(Recover) /\ WF_vars(Expire) /\ WF_vars(Settle)
    /\ \A p \in P : WF_vars(Start(p)) /\ WF_vars(Inspect(p)) /\ WF_vars(Take(p)) /\ WF_vars(Record(p))

\* 结算时，窗口起点之后、到期之前的消息都已实际处理。
Whole == st = "settled" => due \subseteq handled
\* 到期的窗口最终给出结论，不会卡在旧流的截点上。
Ends == <>(st = "settled")
\* 现有流的消息最终全部登记，恢复之后不再停滞。
Drains == <>[](row = inc /\ 1..tail \subseteq done)
=============================================================================
