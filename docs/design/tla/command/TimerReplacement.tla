--------------------------- MODULE TimerReplacement ---------------------------
\* scheduler §5.3、§6.3，ADR-0070。对照 services/scheduler/internal/biz/{decide,register,dispatch}.go
\* 和 internal/data/due.go。只跟踪升版时被替换的一个旧 ID（oldWriter 反例为旧版同版替换），允许两任持有者各有一页。
\* 新 ID、取消与水位由 TimerDispatch 覆盖。主库时钟单调，省略批内其他身份与流去重。
EXTENDS Integers
CONSTANT Fault
Workers == {1, 2}
Locked == {"locked", "before", "after"}
VARIABLES row, due, owner, page, outbox, published, available
vars == <<row, due, owner, page, outbox, published, available>>

Init ==
    /\ row = "open" /\ due = FALSE /\ owner = 1 /\ page = [p \in Workers |-> 0]
    /\ outbox = FALSE /\ published = FALSE /\ available = TRUE

\* 替换事务可以在取锁、取时和提交之间停顿。仅成功提交才使锁内裁决生效。
Lock ==
    /\ row = "open" /\ row' = "locked"
    /\ UNCHANGED <<due, owner, page, outbox, published, available>>
Judge ==
    /\ row = "locked" /\ row' = IF due THEN "after" ELSE "before"
    /\ UNCHANGED <<due, owner, page, outbox, published, available>>
Commit ==
    /\ row \in {"before", "after"}
    /\ row' = IF row = "after" THEN "late" ELSE "early"
    /\ IF row = "before" THEN outbox' = FALSE
       ELSE outbox' \in IF Fault = "oldWriter" THEN BOOLEAN ELSE {TRUE}
    /\ UNCHANGED <<due, owner, page, published, available>>
Abort ==
    /\ row \in Locked /\ row' = "open"
    /\ UNCHANGED <<due, owner, page, outbox, published, available>>
Expire ==
    /\ ~due /\ due' = TRUE
    /\ UNCHANGED <<row, owner, page, outbox, published, available>>
Rewind ==
    /\ Fault = "regression" /\ due /\ due' = FALSE
    /\ UNCHANGED <<row, owner, page, outbox, published, available>>

\* 读页以取得共享行锁并提交为界。旧版无锁扫描可在替换事务中读到上个已提交版本。
Read(p) ==
    /\ p = owner /\ page[p] = 0 /\ due
    /\ row = "open" \/ (Fault = "oldReader" /\ row \in Locked)
    /\ page' = [page EXCEPT ![p] = 1]
    /\ UNCHANGED <<row, due, owner, outbox, published, available>>
Publish(p) ==
    /\ page[p] = 1 /\ available /\ published' = TRUE
    /\ page' = [page EXCEPT ![p] = -1]
    /\ UNCHANGED <<row, due, owner, outbox, available>>
Mark(p) ==
    /\ page[p] = -1
    /\ row' = IF row = "open" THEN "fired" ELSE row
    /\ page' = [page EXCEPT ![p] = 0]
    /\ UNCHANGED <<due, owner, outbox, published, available>>
Discard(p) ==
    /\ page[p] # 0 /\ page' = [page EXCEPT ![p] = 0]
    /\ UNCHANGED <<row, due, owner, outbox, published, available>>
Takeover ==
    /\ owner' = 3 - owner
    /\ UNCHANGED <<row, due, page, outbox, published, available>>

Relay ==
    /\ available /\ outbox /\ Fault # "noRelay"
    /\ published' = TRUE /\ outbox' = FALSE
    /\ UNCHANGED <<row, due, owner, page, available>>
Toggle ==
    /\ available' = ~available
    /\ UNCHANGED <<row, due, owner, page, outbox, published>>
Next ==
    \/ Lock \/ Judge \/ Commit \/ Abort \/ Expire \/ Rewind \/ Takeover \/ Relay \/ Toggle
    \/ \E p \in Workers : Read(p) \/ Publish(p) \/ Mark(p) \/ Discard(p)
Spec == Init /\ [][Next]_vars /\ WF_vars(Relay)

TypeOK ==
    /\ row \in {"open", "early", "late", "fired"} \cup Locked
    /\ due \in BOOLEAN /\ owner \in Workers /\ page \in [Workers -> (-1)..1]
    /\ outbox \in BOOLEAN /\ published \in BOOLEAN /\ available \in BOOLEAN

MaturedRetained == row = "late" => outbox \/ published
EarlySuppressed == row = "early" => ~published
SupplementDelivered == (<>[]available) => ((row = "late") ~> published)
=============================================================================
