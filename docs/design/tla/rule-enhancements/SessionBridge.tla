--------------------------- MODULE SessionBridge ---------------------------
\* rule-streaming.md §2.1。拟扩展 pkg/ruleengine/window.go 与 services/rule/internal/biz/workflow。
\* 一个键，首点 0，末点 2。桥接点 1 可能在两端之后才处理，间隔单位为 gap。
\* 前缀来自 WindowCut，持久游标可恢复，结算超时未提交为停顿，已提交后按水位重试。
\* 省略数值聚合、额度及多键竞争。
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLES bridge, seen, due, proof, start, cursor, emitted
vars == <<bridge, seen, due, proof, start, cursor, emitted>>
Samples == IF bridge THEN {0,1,2} ELSE {0,2}
Expected == IF bridge THEN <<<<0,2>>>> ELSE <<<<0,0>>, <<2,2>>>>

Init ==
    /\ bridge \in BOOLEAN /\ seen = {0} /\ due = 0 /\ proof = 0
    /\ start = 0 /\ cursor = 0 /\ emitted = <<>>

Deliver(i) ==
    /\ i \in Samples /\ seen' = seen \cup {i}
    /\ UNCHANGED <<bridge, due, proof, start, cursor, emitted>>
Wake ==
    /\ due < 3 /\ due' = due + 1
    /\ UNCHANGED <<bridge, seen, proof, start, cursor, emitted>>
Prove ==
    /\ proof < due /\ (Samples \cap (0..(proof+1))) \subseteq seen
    /\ proof' = proof + 1
    /\ UNCHANGED <<bridge, seen, due, start, cursor, emitted>>

\* 只从最早未结算的会话推进，证实边界包含恰隔 gap 的点时必须继续延长。
Fold ==
    /\ cursor < 3 /\ cursor < due /\ Fault # "lost"
    /\ cursor < proof \/ Fault = "early"
    /\ IF (cursor+1) \in seen /\ Fault # "strict"
       THEN /\ cursor' = cursor + 1 /\ UNCHANGED <<start, emitted>>
       ELSE /\ emitted' = Append(emitted, <<start, cursor>>)
            /\ start' = IF cursor = 0 THEN 2 ELSE 3
            /\ cursor' = start'
    /\ UNCHANGED <<bridge, seen, due, proof>>

Next == Wake \/ Prove \/ Fold \/ \E i \in 0..2 : Deliver(i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Fold)
TypeOK ==
    /\ bridge \in BOOLEAN /\ seen \subseteq Samples /\ proof \in 0..due
    /\ due \in 0..3 /\ start \in 0..cursor /\ cursor \in 0..3
    /\ emitted \in Seq((0..2) \X (0..2))
FinalSegments == Len(emitted) <= Len(Expected) /\ emitted = SubSeq(Expected,1,Len(emitted))
Complete == (proof = 3) ~> (emitted = Expected)
=============================================================================
