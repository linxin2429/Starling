------------------------------- MODULE PushScope -------------------------------
\* push §6.3–6.5、§7.1，services/push/internal/biz/{resolver,permission,queue}.go。
\* 一会话、一个设备、一次可见性收缩。旧解析结果不能重新授权；
\* 暂停原因相互独立，恢复前必须清理旧积压。假设当前代解析返回权威结果。
EXTENDS Naturals
CONSTANTS CompareGeneration, ClearQueue, KeepSuspensions
VARIABLES generation, rpc, visible, queued, paused, sentOld, offline
vars == <<generation, rpc, visible, queued, paused, sentOld, offline>>

Init ==
    /\ generation = 1 /\ rpc = 0 /\ visible = TRUE /\ queued = FALSE
    /\ paused = {} /\ sentOld = FALSE /\ offline = FALSE

Refresh ==
    /\ rpc = 0 /\ rpc' = generation
    /\ UNCHANGED <<generation, visible, queued, paused, sentOld, offline>>

Shrink ==
    /\ generation = 1 /\ generation' = 2
    /\ paused' = paused \cup {"scope"}
    /\ UNCHANGED <<rpc, visible, queued, sentOld, offline>>

Return(ok) ==
    /\ rpc # 0 /\ rpc' = 0
    /\ IF ok /\ (rpc = generation \/ ~CompareGeneration)
          THEN /\ visible' = (rpc = 1)
               /\ queued' = (queued /\ (~ClearQueue \/ rpc = 1))
               /\ paused' = IF KeepSuspensions THEN paused \ {"scope"} ELSE {}
          ELSE UNCHANGED <<visible, queued, paused>>
    /\ UNCHANGED <<generation, sentOld, offline>>

Link ==
    /\ offline' = ~offline
    /\ paused' = IF offline THEN paused \ {"upstream"} ELSE paused \cup {"upstream"}
    /\ UNCHANGED <<generation, rpc, visible, queued, sentOld>>

Enqueue ==
    /\ visible /\ queued' = TRUE
    /\ UNCHANGED <<generation, rpc, visible, paused, sentOld, offline>>

Dispatch ==
    /\ paused = {} /\ queued
    /\ queued' = FALSE /\ sentOld' = (generation = 2)
    /\ UNCHANGED <<generation, rpc, visible, paused, offline>>

Next == Refresh \/ Shrink \/ Link \/ Enqueue \/ Dispatch \/ (\E ok \in BOOLEAN : Return(ok))
Spec == Init /\ [][Next]_vars
VisibleOnly == ~sentOld
IndependentPauses == offline => "upstream" \in paused
=============================================================================
