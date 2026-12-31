------------------------------- MODULE Preserve -----------------------------
\* p4-quota §5.1、5.5。services/iam/internal/biz 的租户更新和存量保留。
\* 一键、一个管理员和一次可重跑命令。租户锁内计算及事务提交合并，略去分页和授权。
EXTENDS Naturals
CONSTANT Fault
VARIABLES value, edited, phase, seen, saved, failed
vars == <<value, edited, phase, seen, saved, failed>>

Init == /\ value = 0 /\ edited = FALSE /\ phase = "read"
        /\ seen = 0 /\ saved = 0 /\ failed = FALSE

Edit == /\ ~edited /\ value' = 2 /\ edited' = TRUE
        /\ UNCHANGED <<phase, seen, saved, failed>>

Read == /\ phase = "read" /\ seen' = value /\ phase' = "apply"
        /\ UNCHANGED <<value, edited, saved, failed>>

Apply ==
    LET before == IF Fault = "stale" THEN seen ELSE value
        write == before = 0 \/ (before = 1 /\ Fault = "repeat")
    IN  /\ phase = "apply"
        /\ value' = IF write THEN 1 ELSE value
        /\ saved' = IF write THEN saved + 1 ELSE saved
        /\ UNCHANGED <<edited, seen>>
        /\ \/ /\ phase' = "done" /\ UNCHANGED failed
           \/ /\ ~failed /\ failed' = TRUE
              /\ phase' = IF Fault = "stuck" THEN "unknown" ELSE "read"

Rollback == /\ ~failed /\ phase = "apply" /\ phase' = "read" /\ failed' = TRUE
            /\ UNCHANGED <<seen, value, edited, saved>>

Next == Edit \/ Read \/ Apply \/ Rollback
Spec == Init /\ [][Next]_vars /\ WF_vars(Read) /\ WF_vars(Apply)
ManualWins == edited => value = 2
Once == saved <= 1
Completes == <>(phase = "done" /\ value > 0)
=============================================================================
