------------------------------ MODULE Sampling ------------------------------
\* p4-quota §14，services/device/internal/biz/security_round.go。
\* 三页 MQTT 与配额候选。五个时间单位中，数据库每页用一个，限额服务至多占两个。
\* 只建模 IAM 慢或故障，数据库本身停顿、轮次被调用者取消不保证全覆盖。
EXTENDS Naturals
CONSTANT BoundWait
VARIABLES page, elapsed, waiting, queried
vars == <<page, elapsed, waiting, queried>>
Init == page = 0 /\ elapsed = 0 /\ waiting = 0 /\ queried = FALSE
Query == /\ ~queried /\ page < 3 /\ elapsed < 5
         /\ \E cost \in 0..1 :
             /\ (BoundWait /\ waiting >= 2 => cost = 0)
             /\ waiting' = waiting + cost /\ elapsed' = elapsed + cost
         /\ queried' = TRUE /\ UNCHANGED page
Collect == /\ queried /\ elapsed < 5
           /\ page' = page + 1 /\ elapsed' = elapsed + 1
           /\ queried' = FALSE /\ UNCHANGED waiting
Next == Query \/ Collect
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
WindowsProcessed == <>(page = 3)
=============================================================================
