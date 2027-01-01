----------------------------- MODULE WindowGap -----------------------------
\* 规则设计 §10.5「来源缺口与恢复」。代码位置：
\*   登记     services/rule/internal/data/workflow/{sources,source_progress,telemetry}.go
\*   核对     services/rule/internal/biz/workflow/source_window.go
\*   重新计时 pkg/ruleengine/step.go
\* 一台设备、一个窗口、一个分区，最多 N 条上报，每个时刻至多一条。reps 是完整历史，包含丢失的上报。
\* 窗口给出结论时直接与完整历史比较，因此 Sound 就是「不误报，也不误恢复」，不依赖实现中的标志。
\* Kind："missing" 缺报，"hold" 持续（进入与恢复同长），"count" 滚动计数（两次命中）。
\* 连续、防抖、合并和变化检测没有持久的触发状态，重新计时与 "hold" 未触发时相同，不另建模。
\* 离线窗口不重新计时，见设计中的表格。
\* 求值分三步：读位置与分区界限，读状态与设备缺口，按修订条件提交。观测与结算可以交错，步骤之间可以退出。
\* 省略：inbox 去重（rule/RuleDecision）、旧代唤醒（rule/WaitProof）、两个来源的截点（telemetry-log/Settle）、
\* 生效时段、乱序等待时长（以「过了截止时刻才结算」代替）、采样与接收时刻的差异（每条上报只有一个时刻）。
\* 时刻有界只为限制状态数：一条上报至多 2 个时刻内处理完，上一版本的副本在 Last + 1 之前退出，
\* End 大于任何重新计时后的截止。
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS
    Kind, N, Last, End,
    Skew,    \* 登记副本的时钟最多比接入节点慢多少
    Margin,  \* 登记时刻加上的时钟余量
    First,   \* 先登记设备缺口，再推进位置
    Fresh,   \* 先读位置，再读状态与设备缺口
    Scoped,  \* 认得出设备时只登记这台设备
    Restart, \* 跨越缺口后重新计时，否则像上一版本一样冻结
    Mark,    \* 保存已越过的界限
    Keep,    \* 保留已触发的状态
    Rearm,   \* 缺报重新计时的截止："full" 从界限计满一个宽度，"old" 沿用原截止，"none" 只取消
    Doubt,   \* 计数已触发时，界限之后满一个宽度才判断恢复
    Mixed,   \* 上一版本的副本与本版本并存，此时同分区的其他设备也可能登记缺口
    Exit,    \* 与上一版本并存时，本版本的副本也可能退出一次
    Detect,  \* 发现上一版本写过进度
    Horizon, \* 上一版本最近一次写入之后，仍把多久当作缺口
    Note     \* 没有缺口时也记下上一版本的写入时刻

W == 2
Grace == 1
None == N + 1
Pos == 1..N
VARIABLES
    now, reps, st, lost, blind,  \* 完整历史与处理状态。blind 表示出现过认不出设备的丢失
    dev, part,                   \* 设备缺口与分区界限，0 表示没有
    any, legacy, upd,            \* 上一版本也读写的 gap_end（只记有没有），最后写入者是否为上一版本，它的写入时刻
    old, beat,                   \* 上一版本的副本是否在线，最近一次巡检时刻
    w, cut, obs, tick,           \* 窗口、结算截点、观测与结算两个求值过程
    faults, bad, dropped         \* bad 表示给出过错误结论，dropped 表示没有结论却改变了触发状态
vars == <<now, reps, st, lost, blind, dev, part, any, legacy, upd, old, beat, w, cut, obs, tick, faults, bad, dropped>>
source == <<st, lost, blind, dev, part, any, legacy, upd>>
world == <<now, reps, old, beat>>
ghost == <<bad, dropped>>

Max(a, b) == IF a >= b THEN a ELSE b
Early(a, b) == IF a = 0 THEN b ELSE IF b = 0 \/ a <= b THEN a ELSE b
Oldest(s) == CHOOSE i \in s : \A j \in s : i <= j
T(i) == reps[i].t
V(i) == reps[i].v
All == 1..Len(reps)

\* valid 表示读取之后状态没有被其他过程改过，对应按修订条件提交。
Idle == [at |-> "idle", n |-> 0, ready |-> FALSE, part |-> 0, dev |-> 0, valid |-> FALSE]
\* vf 起点，act 已触发，d 计时截止，hits 命中，doubt 不确定期，q 已收到、不早于当前截止的观测。
Window(on, act) == [on |-> on, vf |-> 1, act |-> act, hits |-> {}, q |-> {},
                    doubt |-> IF Kind = "count" /\ act THEN 1 + W ELSE 0,
                    d |-> IF on /\ Kind = "missing" THEN 1 + Grace ELSE 0]
Init ==
    /\ now = 1 /\ reps = <<>> /\ st = [n \in Pos |-> "new"] /\ lost = {} /\ blind = FALSE
    /\ dev = 0 /\ part = 0 /\ beat = 1 /\ old = Mixed
    \* 升级前可能已有缺口，上一版本的窗口因此冻结。
    /\ any \in (IF Mixed THEN {0, 1} ELSE {0}) /\ legacy = Mixed /\ upd = 1
    \* 缺报的状态行可能还没有建立，持续与计数窗口可能早已触发。
    /\ \E on \in (IF Kind = "missing" THEN BOOLEAN ELSE {TRUE}) :
         \E act \in (IF Kind = "missing" THEN {FALSE} ELSE BOOLEAN) : w = Window(on, act)
    /\ cut = None /\ obs = Idle /\ tick = Idle /\ bad = FALSE /\ dropped = FALSE
    \* 与上一版本并存时，是否叠加本版本的退出由 Exit 决定。
    /\ faults = (IF Mixed /\ ~Exit THEN 1 ELSE 0)

---------------------------------------------------------------------------
\* 位置：连续处理到哪里。"owed" 是已推进位置、尚未登记的缺口，只在 First 为假时出现。
Passed(n) == st[n] \in {"done", "owed"}
Com == CHOOSE c \in 0..N : (\A i \in 1..c : Passed(i)) /\ (c < N => ~Passed(c + 1))

\* 整个分区的界限。最后一次写入来自上一版本时，它可能确认过冻结窗口的上报而没有处理。上一版本随后可能因为别的设备
\* 登记了缺口而冻结，所以没有缺口时也记下它的写入时刻，只是还不生效。
Known == IF Detect /\ legacy /\ (Note \/ any > 0) THEN Max(part, upd + Horizon) ELSE part
Boundary == IF Mixed /\ any = 0 THEN 0 ELSE Known
\* 登记第一个缺口时，已经过去的界限不再生效：上一版本在此之前已经全部退出，没有冻结过窗口。
Base == IF Mixed /\ any = 0 /\ Known < now THEN 0 ELSE Known
\* 本版本的任何写入都保存已知的界限，此后最后写入者不再是上一版本。upd 与 beat 不再使用时归位，减少等价的状态。
Scopes == legacy' = FALSE /\ upd' = 1
Keeps == part' = Known /\ Scopes

Report ==
    /\ Len(reps) < N /\ now <= Last /\ (\A i \in All : T(i) < now)
    /\ \E v \in (IF Kind = "missing" THEN {TRUE} ELSE BOOLEAN) : reps' = Append(reps, [t |-> now, v |-> v])
    /\ UNCHANGED <<source, now, old, beat, w, cut, obs, tick, faults, ghost>>
Tick ==
    /\ now < End /\ now' = now + 1
    /\ \A n \in All : st[n] # "done" => now - T(n) < 2
    /\ old => now <= Last /\ now - beat < 2
    /\ UNCHANGED <<source, reps, old, beat, w, cut, obs, tick, faults, ghost>>

\* 登记时刻取自登记副本的时钟。
Stamp == {(IF now > s THEN now - s ELSE 1) + Margin : s \in 0..Skew}
Open(n) == n \in All /\ st[n] = "new" /\ ~(obs.at # "idle" /\ obs.n = n)
\* 认得出设备：租户事务写设备缺口，再由平台事务推进位置。gap_end 与位置同时更新，上一版本据此冻结。
LoseMark(n) ==
    /\ Scoped /\ First /\ Open(n) /\ st' = [st EXCEPT ![n] = "marked"]
    /\ \E g \in Stamp : dev' = Max(dev, g)
    /\ UNCHANGED <<world, lost, blind, part, any, legacy, upd, w, cut, obs, tick, faults, ghost>>
LoseNext(n) ==
    /\ st[n] = "marked" /\ st' = [st EXCEPT ![n] = "done"] /\ lost' = lost \cup {n}
    /\ any' = (IF Mixed THEN 1 ELSE any) /\ part' = Base /\ Scopes
    /\ UNCHANGED <<world, blind, dev, w, cut, obs, tick, faults, ghost>>
\* 反例：先推进位置，再登记设备缺口。
LoseSkip(n) ==
    /\ Scoped /\ ~First /\ Open(n) /\ st' = [st EXCEPT ![n] = "owed"] /\ lost' = lost \cup {n}
    /\ UNCHANGED <<world, blind, dev, part, any, legacy, upd, w, cut, obs, tick, faults, ghost>>
LoseLate(n) ==
    /\ st[n] = "owed" /\ st' = [st EXCEPT ![n] = "done"]
    /\ \E g \in Stamp : dev' = Max(dev, g)
    /\ UNCHANGED <<world, lost, blind, part, any, legacy, upd, w, cut, obs, tick, faults, ghost>>
\* 认不出设备：界限与位置在同一行，一次写入。Scoped 为假时，认得出设备的丢失也这样登记。
LosePart(n) ==
    /\ Open(n) /\ st' = [st EXCEPT ![n] = "done"] /\ lost' = lost \cup {n} /\ Scopes
    /\ (\E g \in Stamp : part' = Max(Base, g)) /\ any' = (IF Mixed THEN 1 ELSE any)
    /\ blind' \in (IF Scoped THEN {TRUE} ELSE {blind, TRUE})
    /\ UNCHANGED <<world, dev, w, cut, obs, tick, faults, ghost>>
\* 同分区另一台设备的丢失只写它自己的设备缺口，但 gap_end 是共用的，上一版本会冻结全部窗口。已有缺口时与 Beat 相同。
LoseOther ==
    /\ Mixed /\ any = 0 /\ any' = 1 /\ part' = Base /\ Scopes
    /\ UNCHANGED <<world, st, lost, blind, dev, w, cut, obs, tick, faults, ghost>>
\* 本版本的巡检。
Beat ==
    /\ legacy /\ Keeps
    /\ UNCHANGED <<world, st, lost, blind, dev, any, w, cut, obs, tick, faults, ghost>>

---------------------------------------------------------------------------
\* 完整历史是否支持结论。丢失的上报同样计入。
Silent(at) == \A i \in All : T(i) + W <= at \/ T(i) > at
Steady(at, v) ==
    LET in == {i \in All : T(i) + W >= at /\ T(i) <= at} IN in # {} /\ \A i \in in : V(i) = v
Hits(at) == Cardinality({i \in All : V(i) /\ T(i) + W > at /\ T(i) <= at})

Expiry(x) == IF x.hits = {} THEN 0 ELSE T(Oldest(x.hits)) + W
Business(x) == IF Kind = "count" THEN Early(Expiry(x), x.doubt) ELSE x.d
Due(x) == Early(Business(x), IF x.q = {} THEN 0 ELSE T(Oldest(x.q)))

\* 以下都返回 <<窗口, 结论是否错误, 是否给出结论>>。
\* 计数：剔除过期命中后判断进入与恢复。
Count(x, at) ==
    LET y == [x EXCEPT !.hits = {i \in @ : T(i) + W > at}, !.doubt = IF @ > at THEN @ ELSE 0]
        n == Cardinality(y.hits) IN
    IF n >= 2 /\ ~y.act THEN <<[y EXCEPT !.act = TRUE], Hits(at) < 2, TRUE>>
    ELSE IF n < 2 /\ y.act /\ y.doubt = 0 THEN <<[y EXCEPT !.act = FALSE], Hits(at) >= 2, TRUE>>
    ELSE <<y, FALSE, FALSE>>
\* 一条观测参与判断。有效上报本身证明设备没有缺报，因此缺报的恢复总是正确。
Apply(x, n) ==
    CASE Kind = "missing" -> <<[x EXCEPT !.act = FALSE, !.d = T(n) + W], FALSE, TRUE>>
      [] Kind = "hold" -> <<[x EXCEPT !.d = IF V(n) = x.act THEN 0 ELSE IF @ = 0 THEN T(n) + W ELSE @], FALSE, FALSE>>
      [] OTHER -> Count(IF V(n) THEN [x EXCEPT !.hits = @ \cup {n}] ELSE x, T(n))
\* 业务截止到达。
Conclude(x, at) ==
    CASE Kind = "missing" -> <<[x EXCEPT !.act = TRUE, !.d = 0], ~Silent(at), TRUE>>
      [] Kind = "hold" -> <<[x EXCEPT !.act = ~@, !.d = 0], ~Steady(at, ~x.act), TRUE>>
      [] OTHER -> Count(x, at)
\* 结算最早的时刻，同刻的观测先于截止。
Step(x) ==
    LET at == Due(x)
        head == x.q # {} /\ T(Oldest(x.q)) = at
        a == IF head THEN Apply([x EXCEPT !.q = @ \ {Oldest(@)}], Oldest(x.q)) ELSE <<x, FALSE, FALSE>>
        b == IF Business(a[1]) = at THEN Conclude(a[1], at) ELSE <<a[1], FALSE, FALSE>> IN
    <<b[1], a[2] \/ b[2], a[3] \/ b[3]>>
\* 收到一条观测。早于起点的不参与，不早于当前截止的先排队。
Observe(x, n) ==
    IF T(n) < x.vf THEN <<x, FALSE, FALSE>>
    ELSE LET y == [x EXCEPT !.on = TRUE] IN
         IF Due(y) # 0 /\ T(n) >= Due(y) THEN <<[y EXCEPT !.q = @ \cup {n}], FALSE, FALSE>> ELSE Apply(y, n)

\* 重新计时：丢弃计时、命中和不晚于界限的排队观测，保留已触发的状态。
Resume(x, g) ==
    LET from == g + 1
        y == [x EXCEPT !.vf = IF Mark THEN from ELSE @, !.act = IF Keep THEN @ ELSE FALSE, !.hits = {},
                       !.q = {i \in @ : T(i) > g},
                       !.d = 0, !.doubt = IF Kind = "count" /\ x.act /\ Doubt THEN from + W ELSE 0] IN
    IF Kind # "missing" \/ x.act THEN y
    ELSE [y EXCEPT !.on = TRUE, !.d =
            CASE Rearm = "full" -> Max(IF x.on THEN x.d ELSE 1 + Grace, from + W)
              [] Rearm = "old" -> x.d
              [] OTHER -> 0]

Crossed(job) == Max(job.part, job.dev) >= w.vf
\* 计划时刻改变就登记新代的等待，旧代连同它的截点一起作废。
Save(r, woken) ==
    /\ w' = r[1] /\ cut' = IF woken \/ Due(r[1]) # Due(w) THEN None ELSE cut
    /\ bad' = (bad \/ r[2]) /\ dropped' = (dropped \/ (r[1].act # w.act /\ ~r[3]))
Stale(job) == IF w' = w THEN job ELSE [job EXCEPT !.valid = FALSE]

---------------------------------------------------------------------------
\* 缺报规则生效时为每台设备登记首报等待，处理之前没有状态行。
Activate ==
    /\ ~w.on /\ w' = [w EXCEPT !.on = TRUE, !.d = 1 + Grace] /\ obs' = Stale(obs) /\ tick' = Stale(tick)
    /\ UNCHANGED <<world, source, cut, faults, ghost>>

\* 观测求值。前序位置都处理完才能继续。
ObsRead ==
    /\ \E n \in All :
         /\ st[n] = "new" /\ Com >= n - 1 /\ obs.at = (IF Fresh THEN "idle" ELSE "loaded") /\ (~Fresh => obs.n = n)
         /\ obs' = [obs EXCEPT !.at = IF Fresh THEN "read" ELSE "both", !.n = n, !.part = Boundary]
    /\ UNCHANGED <<world, source, w, cut, tick, faults, ghost>>
ObsLoad ==
    /\ IF Fresh THEN obs.at = "read" /\ obs' = [obs EXCEPT !.at = "both", !.dev = dev, !.valid = TRUE]
       ELSE obs.at = "idle" /\ \E n \in All :
              st[n] = "new" /\ obs' = [Idle EXCEPT !.at = "loaded", !.n = n, !.dev = dev, !.valid = TRUE]
    /\ UNCHANGED <<world, source, w, cut, tick, faults, ghost>>
\* 普通观测的写入与位置合并为一步，之间退出时由 inbox 去重。
ObsCommit ==
    /\ obs.at = "both" /\ obs' = Idle
    /\ IF ~obs.valid THEN UNCHANGED <<w, cut, st, part, legacy, upd, ghost>>
       ELSE /\ st' = [st EXCEPT ![obs.n] = "done"] /\ Keeps
            /\ IF Crossed(obs) /\ ~Restart THEN UNCHANGED <<w, cut, ghost>>
               ELSE Save(Observe(IF Crossed(obs) THEN Resume(w, Max(obs.part, obs.dev)) ELSE w, obs.n), FALSE)
    /\ tick' = Stale(tick) /\ UNCHANGED <<world, lost, blind, dev, any, faults>>

\* 到期结算。首次固定流尾，前序补齐之前保留原截点重试。
SetCut ==
    /\ cut = None /\ tick.at = "idle" /\ Due(w) # 0 /\ now > Due(w) /\ cut' = Len(reps)
    /\ UNCHANGED <<world, source, w, obs, tick, faults, ghost>>
TickRead ==
    /\ cut # None /\ tick.at = (IF Fresh THEN "idle" ELSE "loaded")
    /\ tick' = [tick EXCEPT !.at = IF Fresh THEN "read" ELSE "both", !.ready = Com >= cut, !.part = Boundary]
    /\ UNCHANGED <<world, source, w, cut, obs, faults, ghost>>
TickLoad ==
    /\ tick.at = (IF Fresh THEN "read" ELSE "idle") /\ (tick.at = "idle" => cut # None)
    /\ tick' = IF cut = None THEN Idle
               ELSE [tick EXCEPT !.at = IF Fresh THEN "both" ELSE "loaded", !.dev = dev, !.valid = TRUE]
    /\ UNCHANGED <<world, source, w, cut, obs, faults, ghost>>
TickCommit ==
    /\ tick.at = "both" /\ tick' = Idle
    /\ IF cut = None \/ ~tick.valid THEN UNCHANGED <<w, cut, ghost>>
       ELSE IF Crossed(tick)
            THEN IF Restart THEN Save(<<Resume(w, Max(tick.part, tick.dev)), FALSE, FALSE>>, TRUE)
                 ELSE UNCHANGED <<w, cut, ghost>>
            ELSE IF tick.ready THEN Save(Step(w), TRUE) ELSE UNCHANGED <<w, cut, ghost>>
    /\ obs' = Stale(obs) /\ UNCHANGED <<world, source, faults>>

\* 副本退出：丢弃进行中的求值，登记到一半的丢失由重投从头处理，重投也可能成功。
Crash ==
    /\ faults = 0 /\ faults' = 1 /\ obs' = Idle /\ tick' = Idle
    /\ st' = [n \in Pos |-> CASE st[n] = "marked" -> "new" [] st[n] = "owed" -> "done" [] OTHER -> st[n]]
    /\ UNCHANGED <<world, lost, blind, dev, part, any, legacy, upd, w, cut, ghost>>

---------------------------------------------------------------------------
\* 上一版本只认识 gap_end。有缺口时冻结全部窗口，冻结窗口的上报直接确认，等于又丢了一条。
Wrote == legacy' = TRUE /\ upd' = now
OldObserve(n) ==
    /\ old /\ Open(n) /\ Com >= n - 1 /\ st' = [st EXCEPT ![n] = "done"]
    /\ IF any > 0
       \* 读取遥测日志时，确认不经过进度行，留不下写入记录。
       THEN lost' = lost \cup {n} /\ UNCHANGED <<w, cut, ghost>> /\ (Wrote \/ UNCHANGED <<legacy, upd>>)
       ELSE Save(Observe(w, n), FALSE) /\ Wrote /\ UNCHANGED lost
    /\ obs' = Stale(obs) /\ tick' = Stale(tick) /\ UNCHANGED <<world, blind, dev, part, any, faults>>
OldLose(n) ==
    /\ old /\ Open(n) /\ st' = [st EXCEPT ![n] = "done"] /\ lost' = lost \cup {n} /\ blind' = TRUE
    /\ any' = 1 /\ Wrote
    /\ UNCHANGED <<world, dev, part, w, cut, obs, tick, faults, ghost>>
OldSettle ==
    /\ old /\ any = 0 /\ cut # None /\ Com >= cut /\ Save(Step(w), TRUE)
    /\ obs' = Stale(obs) /\ tick' = Stale(tick) /\ UNCHANGED <<world, source, faults>>
\* 巡检由每个副本对每个分区定期执行。
OldBeat ==
    /\ old /\ beat < now /\ beat' = now /\ Wrote
    /\ UNCHANGED <<now, reps, old, st, lost, blind, dev, part, any, w, cut, obs, tick, faults, ghost>>
OldExit ==
    /\ old /\ old' = FALSE /\ beat' = 1
    /\ UNCHANGED <<now, reps, source, w, cut, obs, tick, faults, ghost>>

Next ==
    \/ Report \/ Tick \/ Activate \/ ObsRead \/ ObsLoad \/ ObsCommit
    \/ SetCut \/ TickRead \/ TickLoad \/ TickCommit \/ Crash \/ LoseOther \/ Beat \/ OldSettle \/ OldBeat \/ OldExit
    \/ \E n \in Pos : LoseMark(n) \/ LoseNext(n) \/ LoseSkip(n) \/ LoseLate(n) \/ LosePart(n) \/ OldObserve(n) \/ OldLose(n)
\* 只要求已经开始的处理会继续。丢失、退出和新的上报都不保证发生，也不保证停止。
Spec == Init /\ [][Next]_vars
    /\ WF_vars(Tick) /\ WF_vars(Activate) /\ WF_vars(ObsRead) /\ WF_vars(ObsLoad) /\ WF_vars(ObsCommit)
    /\ WF_vars(SetCut) /\ WF_vars(TickRead) /\ WF_vars(TickLoad) /\ WF_vars(TickCommit)
    /\ WF_vars(OldBeat) /\ WF_vars(OldExit)
    /\ \A n \in Pos : WF_vars(LoseNext(n)) /\ WF_vars(LoseLate(n))

---------------------------------------------------------------------------
TypeOK ==
    /\ now \in 1..End /\ st \in [Pos -> {"new", "marked", "owed", "done"}] /\ lost \subseteq Pos
    /\ w.on \in BOOLEAN /\ w.act \in BOOLEAN /\ w.q \subseteq All /\ w.hits \subseteq All
    /\ cut \in 0..None /\ dev \in 0..(End + Margin) /\ part \in 0..(End + Margin + Horizon)
\* 不误报也不误恢复：每个结论都与包含丢失上报的完整历史一致。
Sound == ~bad
\* 已触发的状态只由结论改变，缺口本身不改变它。
Kept == ~dropped
\* 认得出设备的丢失不影响同分区的其他设备，它们只受分区界限影响。上一版本在线时按分区冻结，不在此列。
Isolated == (~Mixed /\ part > 0) => blind
\* 缺口之后无需停用再启用就能继续判断。上报总会停止，因此缺报最终触发，计数最终恢复，
\* 持续窗口最终符合缺口之后最后一条上报。
Settled ==
    CASE Kind = "missing" -> w.on /\ w.act
      [] Kind = "count" -> ~w.act
      [] OTHER -> LET m == Len(reps) IN
           (m > 0 /\ m \notin lost /\ T(m) > Max(dev, Boundary)) => w.act = V(m)
Resumes == <>[]Settled
=============================================================================
