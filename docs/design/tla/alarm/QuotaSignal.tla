--------------------------- MODULE QuotaSignal -----------------------------
\* alarm §6.9、rule-runtime §7、p4-quota §9.4 和 §10.3，pkg/ruleengine/evidence.go。
\* 一个已启用策略和一个 data 配额范围，限额 100。省略跨租户、限额更新和非比例模板。
\* 旧样本不能覆盖新决定。缺失时保持原状态，后续首个完整回落桶是唯一的解除机会。
EXTENDS Naturals
CONSTANTS RequireAdjacent, CheckWindow
VARIABLES tick, watching, outbox, last, active
vars == <<tick, watching, outbox, last, active>>

\* 第一个桶 90，第二个桶缺失，第三、四个桶均为 80。
Value(i) == IF i = 1 THEN 90 ELSE 80
Init ==
    /\ tick = 0 /\ watching = FALSE /\ outbox = {} /\ last = 0 /\ active = FALSE

Sample ==
    /\ tick < 4 /\ tick' = tick + 1
    /\ IF tick' = 2
       THEN UNCHANGED <<watching, outbox>>
       ELSE /\ watching' = (Value(tick') > 80)
            /\ outbox' = IF watching \/ watching' THEN outbox \cup {tick'} ELSE outbox
    /\ UNCHANGED <<last, active>>

Deliver(i) ==
    /\ ~CheckWindow \/ i > last
    /\ active' = IF ~active THEN Value(i) >= 90
                 ELSE Value(i) > 80 \/ (RequireAdjacent /\ i # last + 1)
    /\ last' = i
    /\ UNCHANGED <<tick, watching, outbox>>

Next == Sample \/ (\E i \in outbox : Deliver(i))
Spec == Init /\ [][Next]_vars
NoWindowRegression == [][last' >= last]_vars
CompleteLowClears == last = 3 => ~active
=============================================================================
