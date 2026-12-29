-------------------------- MODULE ScopedRelease --------------------------
\* rule-control.md §4。services/rule/internal/data/{activation,directory}.go 拟扩展。
\* 两个选择器均含 A，B 不在批内。T 前后各一次输入，旧副本只懂基础版。
\* 目录锁序列化暂停和提交，提交应答不明由查表恢复。仅看一批，省略回滚的新批。
EXTENDS Naturals
CONSTANTS Fault, Mixed
Keys == {"A","B"} \X {1,2}
VARIABLES stage, paused, capable, sealed, results, invalid
vars == <<stage, paused, capable, sealed, results, invalid>>
Init ==
    /\ stage = "ready" /\ paused = FALSE /\ capable = ~Mixed /\ sealed = FALSE
    /\ results = [k \in Keys |-> 0] /\ invalid = FALSE

Pause ==
    /\ paused' = TRUE /\ UNCHANGED <<stage, capable, sealed, results, invalid>>
Upgrade ==
    /\ capable' = TRUE /\ UNCHANGED <<stage, paused, sealed, results, invalid>>

\* 旧目录一旦获准覆盖 T，待切换的候选须改用更晚的生效点。此轮以失效结束。
Extend ==
    /\ stage = "ready" /\ sealed' = TRUE
    /\ UNCHANGED <<stage, paused, capable, results, invalid>>

Finish ==
    /\ stage = "ready" /\ Fault # "lost"
    /\ stage' = IF (paused /\ Fault # "pause") \/ (sealed /\ Fault # "bound") \/ ~capable
                THEN "rejected" ELSE "switched"
    /\ invalid' = (stage' = "switched" /\ (paused \/ sealed \/ ~capable))
    /\ UNCHANGED <<paused, capable, sealed, results>>

Select(k, old) ==
    LET new == stage = "switched" /\ k[2] = 2
               /\ (k[1] = "A" \/ Fault = "all") IN
    /\ k[2] = 1 \/ stage # "ready" \/ sealed
    /\ ~old \/ ~new \/ Fault = "stale"
    /\ results[k] = 0
    /\ results' = [results EXCEPT ![k] =
           IF old \/ ~new THEN 1 ELSE IF Fault = "overlap" THEN 3 ELSE 2]
    /\ UNCHANGED <<stage, paused, capable, sealed, invalid>>

Next == Pause \/ Upgrade \/ Extend \/ Finish \/ \E k \in Keys, old \in BOOLEAN : Select(k,old)
Spec == Init /\ [][Next]_vars /\ WF_vars(Finish)
TypeOK ==
    /\ stage \in {"ready","switched","rejected"} /\ results \in [Keys -> 0..3]
    /\ paused \in BOOLEAN /\ capable \in BOOLEAN /\ sealed \in BOOLEAN /\ invalid \in BOOLEAN
OneVersion ==
    /\ ~invalid
    /\ \A k \in Keys : results[k] = 0 \/
         results[k] = IF stage = "switched" /\ k = <<"A",2>> THEN 2 ELSE 1
Resolved == <>(stage # "ready")
=============================================================================
