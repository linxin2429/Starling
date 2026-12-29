--------------------------- MODULE CronHistory ----------------------------
\* p3-scheduler.md §5、7.2、13.1。services/scheduler/internal/biz/{cron_control,cron_dispatch,cron_history}.go。
\* 旧版待发与新版 GAP 可相邻。可查流水不能有洞，迟到确认不能结清另一个计划点。
\* 最多三个序号，其中至多一次迟到换版，折叠日历计算与数据库事务，不处理分区淘汰。
EXTENDS Naturals
CONSTANT Fault
Ids == 1..3
VARIABLES revision, last, settled, pending, accepted, published, gaps, seen, hint, available
history == <<revision, last, settled, pending, accepted, published, gaps>>
vars == <<history, seen, hint, available>>

Init ==
    /\ revision = 1 /\ last = 0 /\ settled = 0 /\ pending = 0
    /\ accepted = {} /\ published = {} /\ gaps = {} /\ seen = 0
    /\ hint = 0 /\ available = TRUE

Decide ==
    /\ pending = 0 /\ last < 3
    /\ pending' = last + 1 /\ last' = last + 1
    /\ UNCHANGED <<revision, settled, accepted, published, gaps, seen, hint, available>>

\* 旧版还有未决定且过期的计划点，追加一条 GAP，已决定的待发快照保留。
Replace ==
    /\ last < 3 /\ revision = 1
    /\ revision' = 2 /\ last' = last + 1
    /\ gaps' = gaps \cup {last'}
    /\ settled' = IF pending = 0 \/ Fault = "exposeGap" THEN last' ELSE settled
    /\ UNCHANGED <<pending, accepted, published, seen, hint, available>>

\* 旧副本发出后丢回包或崩溃，后继重发同一序号，旧回执仍可能迟到。
Send ==
    /\ pending # 0
    /\ accepted' = accepted \cup {pending}
    /\ UNCHANGED <<revision, last, settled, pending, published, gaps, seen, hint, available>>

Confirm(id) ==
    /\ pending # 0
    /\ id = pending \/ Fault = "noPendingCAS"
    /\ published' = published \cup {pending}
    /\ pending' = 0 /\ settled' = last
    /\ UNCHANGED <<revision, last, accepted, gaps, seen, hint, available>>

\* 提示可丢、可早到。登记方重启、PG 不可用均可打断对账，已提交进度保留。
Notify(id) ==
    /\ hint' = IF id > hint THEN id ELSE hint
    /\ UNCHANGED <<history, seen, available>>

Toggle ==
    /\ available' = ~available
    /\ UNCHANGED <<history, seen, hint>>

Reconcile ==
    /\ available /\ (Fault # "noScan" \/ seen < hint)
    /\ seen < settled \/ (Fault = "trustHint" /\ seen < hint)
    /\ seen' = seen + 1
    /\ UNCHANGED <<history, hint, available>>

Next ==
    \/ Decide \/ Replace \/ Send \/ Reconcile \/ Toggle
    \/ \E id \in accepted : Confirm(id) \/ Notify(id)

Spec == Init /\ [][Next]_vars /\ WF_vars(Reconcile)
TypeOK ==
    /\ revision \in {1, 2} /\ last \in 0..3 /\ settled \in 0..3 /\ pending \in 0..3
    /\ accepted \subseteq Ids /\ published \subseteq Ids /\ gaps \subseteq Ids
    /\ seen \in 0..3 /\ hint \in 0..3 /\ available \in BOOLEAN
ContiguousHistory ==
    /\ settled = (IF pending = 0 THEN last ELSE pending - 1)
    /\ (1..settled) \subseteq (published \cup gaps)
    /\ seen <= settled
PublishedByOwnAck == published \subseteq accepted
\* 只在对账持续可用时要求追齐，系统可以一直故障，不承诺待发一定收到 PubAck。
CatchUp == (<>[]available) => (\A id \in Ids : (settled >= id) ~> (seen >= id))
=============================================================================
