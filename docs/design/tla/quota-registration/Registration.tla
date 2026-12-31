--------------------------- MODULE Registration ----------------------------
\* p4-credentials §14.1、p4-quota §14、pkg/ruleengine/evidence.go。
\* 只建模单策略已鉴权的 5 分钟桶；不展开采样、策略换版与下游通知。
EXTENDS Naturals

CONSTANTS CheckNewer, ResetGap, RequireComplete, ClearAfter
VARIABLES partial, last, zeros, active, seen
vars == <<partial, last, zeros, active, seen>>

Init ==
    /\ partial \in BOOLEAN
    /\ last = 0 /\ zeros = 0 /\ active = FALSE /\ seen = {}

\* 第 3 桶要么不完整，要么有 1 次异常，两个情况均不能计入解除。
Value(i) == IF i = 1 THEN 5 ELSE IF i = 3 /\ ~partial THEN 1 ELSE 0
Complete(i) == i # 3 \/ ~partial

Deliver(i) ==
    /\ ~CheckNewer \/ i > last
    /\ last' = i /\ seen' = seen \cup {i}
    /\ UNCHANGED partial
    /\ LET start == IF ResetGap /\ i # last + 1 THEN 0 ELSE zeros
           low == Value(i) = 0 /\ (Complete(i) \/ ~RequireComplete)
       IN /\ zeros' = IF active /\ low THEN start + 1 ELSE 0
          /\ active' = IF active THEN zeros' < ClearAfter ELSE Value(i) >= 5

Next == \E i \in 1..6 : Deliver(i)
Spec == Init /\ [][Next]_vars

NewestOnly == \A i \in seen : i <= last
NoEarlyClear == (1 \in seen /\ ~(4..6 \subseteq seen)) => active
ThreeZerosClear == (4..6 \subseteq seen) ~> ~active
=============================================================================
