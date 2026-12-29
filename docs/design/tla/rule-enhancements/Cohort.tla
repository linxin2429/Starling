------------------------------ MODULE Cohort ------------------------------
\* rule-streaming.md §4～5。拟扩展 pkg/ruleengine/window.go、services/rule/internal/data/workflow。
\* 两个来源或成员，第一代可被整体替换；每代每来源一次达标贡献，可能重投、乱序。
\* 只检验一段内的首次满足，省略数值更新、采样覆盖及同代恢复后再触发。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
IDs == {1,2}
VARIABLES epoch, seen, total, alerts, wrong
vars == <<epoch, seen, total, alerts, wrong>>
Init ==
    /\ epoch = 1 /\ seen = {} /\ total = 0 /\ alerts = 0 /\ wrong = FALSE

Contribute(e, i) ==
    /\ e = epoch \/ Fault = "old"
    /\ seen' = IF e = epoch THEN seen \cup {i} ELSE seen
    /\ total' = IF i \notin seen \/ Fault = "duplicate" THEN total + 1 ELSE total
    /\ wrong' = (wrong \/ e # epoch)
    /\ UNCHANGED <<epoch, alerts>>

Change ==
    /\ epoch = 1 /\ epoch' = 2
    /\ seen' = {} /\ total' = 0 /\ alerts' = 0
    /\ UNCHANGED wrong

Settle ==
    /\ total >= 2 /\ Fault # "lost"
    /\ alerts = 0 \/ Fault = "repeat"
    /\ alerts' = alerts + 1
    /\ UNCHANGED <<epoch, seen, total, wrong>>

Next == Change \/ Settle \/ \E i,e \in IDs : Contribute(e,i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Settle)
TypeOK ==
    /\ epoch \in IDs /\ seen \subseteq IDs /\ total \in Nat /\ alerts \in Nat /\ wrong \in BOOLEAN
Distinct == ~wrong /\ total = Cardinality(seen) /\ alerts <= 1 /\ (alerts = 1 => seen = IDs)
CaughtUp == \A e \in IDs : (epoch = e /\ seen = IDs) ~> (epoch # e \/ alerts = 1)
=============================================================================
