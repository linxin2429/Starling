------------------------------ MODULE TimerRetry ------------------------------
\* scheduler §5.3、§6.1，ADR-0070 的幂等前提。对照 services/scheduler/internal/biz/{register,decide}.go。
\* 同一租户、定时器身份、版本。A 和 B 为两个不同内容的意图，均立即到期，尚未扫描。
\* 一次动作提交一个租户组。回滚为停顿，丢回复或其他组失败后仍可重试。省略配额和实际锁。
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Shapes, Remember, Supplement, Forget
Intents == {"A", "B"}
VARIABLES shape, calls, db
vars == <<shape, calls, db>>

\* issued 的序号就是 fire_id，末项是当前行，前缀仅供性质核对。按意图保存回执。
Init ==
    /\ shape \in Shapes
    /\ calls = [i \in Intents |-> 0]
    /\ db = [issued |-> <<>>, receipts |-> [i \in Intents |-> 0], outbox |-> {}]

Apply(s, i) ==
    LET old == Len(s.issued) IN
    IF s.receipts[i] # 0 \/ (old > 0 /\ s.issued[old] = i)
    THEN s
    ELSE [issued |-> Append(s.issued, i),
          receipts |-> IF Remember THEN [s.receipts EXCEPT ![i] = old + 1] ELSE s.receipts,
          outbox |-> IF Supplement /\ old > 0 THEN s.outbox \cup {old} ELSE s.outbox]

\* A 提交后可以原样重试一次，B 可以在两个独立调用之间先提交。
SubmitA ==
    /\ calls["A"] < 2
    /\ calls' = [calls EXCEPT !["A"] = @ + 1]
    /\ LET a == Apply(db, "A") IN db' = IF shape = "batch" THEN Apply(a, "B") ELSE a
    /\ UNCHANGED shape
SubmitB ==
    /\ shape = "split" /\ calls["B"] = 0
    /\ calls' = [calls EXCEPT !["B"] = 1]
    /\ db' = Apply(db, "B")
    /\ UNCHANGED shape
Lose ==
    /\ Forget /\ db.receipts["A"] # 0
    /\ db' = [db EXCEPT !.receipts["A"] = 0]
    /\ UNCHANGED <<shape, calls>>
Next == SubmitA \/ SubmitB \/ Lose
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ shape \in {"batch", "split"} /\ calls \in [Intents -> 0..2]
    /\ db.issued \in Seq(Intents) /\ Len(db.issued) <= 4
    /\ db.receipts \in [Intents -> 0..4] /\ db.outbox \subseteq 1..3
IntentOnce ==
    LET expected == IF shape = "batch" /\ calls["A"] > 0 THEN Intents
                    ELSE {i \in Intents : calls[i] > 0}
    IN /\ {db.issued[n] : n \in 1..Len(db.issued)} = expected
       /\ Len(db.issued) = Cardinality(expected)
ReplacedRetained == db.outbox = 1..(Len(db.issued) - 1)
==============================================================================
