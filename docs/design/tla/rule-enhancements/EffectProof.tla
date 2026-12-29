---------------------------- MODULE EffectProof ----------------------------
\* rule-control.md §5。拟扩展 services/{command,rule}/internal 的证据读取与核对。
\* 一条已应答命令和一条可能并发的命令，一个观测窗。B 的投影可迟于 A 的证据。
\* 归属查询在窗口后从 command 主库取得全体可能写出者。省略设备可信度和阈值计算。
EXTENDS Naturals
CONSTANT Fault
VARIABLES concurrent, sample, observed, knownB, due, proof, expired, result
vars == <<concurrent, sample, observed, knownB, due, proof, expired, result>>

Init ==
    /\ concurrent \in BOOLEAN /\ sample \in {"high","low","history","before","gap"}
    /\ observed = FALSE /\ knownB = FALSE /\ due = FALSE
    /\ proof = "none" /\ expired = FALSE /\ result = "open"

Observe ==
    /\ observed' = TRUE
    /\ UNCHANGED <<concurrent, sample, knownB, due, proof, expired, result>>
FeedbackB ==
    /\ concurrent /\ knownB' = TRUE
    /\ UNCHANGED <<concurrent, sample, observed, due, proof, expired, result>>
End ==
    /\ due' = TRUE
    /\ UNCHANGED <<concurrent, sample, observed, knownB, proof, expired, result>>
Verify ==
    /\ due /\ proof = "none"
    /\ proof' = IF knownB \/ (concurrent /\ Fault # "local") THEN "multiple" ELSE "unique"
    /\ UNCHANGED <<concurrent, sample, observed, knownB, due, expired, result>>
Timeout ==
    /\ due /\ result = "open" /\ expired' = TRUE
    /\ UNCHANGED <<concurrent, sample, observed, knownB, due, proof, result>>

Close ==
    /\ result = "open" /\ Fault # "lost"
    /\ expired \/ (observed /\ proof # "none") \/ Fault = "ack"
    /\ result' = IF Fault = "ack" THEN "met"
                 ELSE IF expired \/ proof # "unique" THEN "unknown"
                 ELSE IF sample = "low" THEN "miss"
                 ELSE IF sample = "high" \/ Fault = "old" THEN "met" ELSE "unknown"
    /\ UNCHANGED <<concurrent, sample, observed, knownB, due, proof, expired>>

Next == Observe \/ FeedbackB \/ End \/ Verify \/ Timeout \/ Close
Spec == Init /\ [][Next]_vars /\ WF_vars(Close)
TypeOK ==
    /\ concurrent \in BOOLEAN /\ observed \in BOOLEAN /\ knownB \in BOOLEAN
    /\ due \in BOOLEAN /\ expired \in BOOLEAN /\ proof \in {"none","unique","multiple"}
    /\ result \in {"open","met","miss","unknown"}
Attributed ==
    result \in {"met","miss"} =>
        /\ due /\ observed /\ ~expired /\ ~concurrent /\ proof = "unique"
        /\ IF result = "met" THEN sample = "high" ELSE sample = "low"
Final == (expired \/ (observed /\ proof # "none")) ~> (result # "open")
=============================================================================
