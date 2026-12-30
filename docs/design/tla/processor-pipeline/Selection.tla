----------------------------- MODULE Selection -----------------------------
\* processor §6.12，pkg/mq/ingest 与 processor/internal/data/plan_session.go。
\* 两个位置属于同一回收块。旧写者逐条写，新写者原子提交。
\* 以写入顺序抽象流序号，忽略分片、字节编码及关闭后的物理清理（PlanRetirement）。
EXTENDS Naturals, Sequences
CONSTANTS Probe, Match, ReadBack, Check, Mixed
VARIABLES log, known, high, step, chosen, closed, bad, retry
vars == <<log, known, high, step, chosen, closed, bad, retry>>
Ids == {1,2}
Max(a,b) == IF a >= b THEN a ELSE b
Has(i) == \E j \in 1..Len(log) : log[j][1] = i
Winner(i) == IF Has(i) THEN log[CHOOSE j \in 1..Len(log) : log[j][1] = i][2] ELSE "none"
Init ==
    /\ log = <<>> /\ known = 0 /\ high = 0 /\ step = "open"
    /\ chosen = "none" /\ closed = FALSE /\ bad = {} /\ retry = FALSE
Old(i) ==
    /\ ~Has(i) /\ \E writer \in (IF Mixed THEN {"old","new"} ELSE {"new"}) :
        log' = Append(log, <<i,writer>>)
    /\ UNCHANGED <<known, high, step, chosen, closed, bad, retry>>
\* 乱序确认推迟到连续时应用。破坏配置允许跨过旧写者或更早的未确认项。
Ack(j) ==
    /\ j \in 1..Len(log) /\ j > known /\ log[j][2] = "new"
    /\ (j = known+1 \/ ~Match)
    /\ known' = j /\ high' = Max(high,log[j][1])
    /\ UNCHANGED <<log, step, chosen, closed, bad, retry>>
Open ==
    LET skip == high < 2 /\ (~Probe \/ Len(log) = known) IN
    /\ step = "open"
    /\ bad' = IF skip /\ Has(2) THEN bad \cup {"lookup"} ELSE bad
    /\ step' = IF closed THEN "exit" ELSE IF ~skip /\ Has(2) THEN "read" ELSE "write"
    /\ UNCHANGED <<log, known, high, chosen, closed, retry>>
\* 先写过位置 1 时允许只提交位置 2。两个位置可同时写，亦可与旧写者冲突。
Write ==
    /\ step = "write"
    /\ \E batch \in {<<2>>,<<2,1>>}, outcome \in {"ack","lost","failed"} :
        LET ok == outcome # "failed" /\ \A j \in 1..Len(batch) : ~Has(batch[j])
            local == (ok /\ outcome = "ack") \/ ~ReadBack IN
        /\ log' = IF ok THEN log \o [j \in 1..Len(batch) |-> <<batch[j],"new">>] ELSE log
        /\ step' = IF local THEN "verify" ELSE "read"
        /\ chosen' = IF local THEN "new" ELSE "none"
        /\ bad' = IF local /\ (~ok \/ outcome # "ack") THEN bad \cup {"ack"} ELSE bad
    /\ UNCHANGED <<known, high, closed, retry>>
Read ==
    /\ step = "read" /\ chosen' = Winner(2)
    /\ step' = IF Has(2) THEN "verify" ELSE "exit"
    /\ UNCHANGED <<log, known, high, closed, bad, retry>>
Close ==
    /\ ~closed /\ closed' = TRUE
    /\ UNCHANGED <<log, known, high, step, chosen, bad, retry>>
Verify ==
    /\ step = "verify"
    /\ \E ack \in BOOLEAN :
        LET send == ack /\ (~closed \/ ~Check) IN
        /\ bad' = IF send /\ (closed \/ chosen # Winner(2)) THEN bad \cup {"guard"} ELSE bad
        /\ step' = "exit"
    /\ UNCHANGED <<log, known, high, chosen, closed, retry>>
Restart ==
    /\ ~retry /\ retry' = TRUE /\ known' = 0 /\ high' = 0
    /\ step' = "open" /\ chosen' = "none" /\ UNCHANGED <<log, closed, bad>>
Next == Open \/ Write \/ Read \/ Close \/ Verify \/ Restart \/ (\E i \in Ids : Old(i) \/ Ack(i))
Spec == Init /\ [][Next]_vars
Fresh == "lookup" \notin bad
Confirmed == "ack" \notin bad
Verified == "guard" \notin bad
=============================================================================
