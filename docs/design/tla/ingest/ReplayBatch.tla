----------------------------- MODULE ReplayBatch -----------------------------
(***************************************************************************)
(* data §6.9～6.10、§7.3。实现 services/data/internal/biz/dlq/step.go、    *)
(* services/data/internal/data/dlq/step.go。                                *)
(* 一个任务处理一条可重放消息，必须在有持久计数后才能删除。               *)
(* 不含并发运维丢弃、其他任务删除、过期、不可重放类型和新进入的死信。     *)
(***************************************************************************)
CONSTANT CommitFirst
VARIABLES task, sent, pubAck, counted, deleted
vars == <<task, sent, pubAck, counted, deleted>>
Init ==
    /\ task = "queued" /\ sent = FALSE /\ pubAck = FALSE
    /\ counted = FALSE /\ deleted = FALSE
Plan ==
    /\ task = "queued" /\ task' = "audited"
    /\ UNCHANGED <<sent, pubAck, counted, deleted>>
Publish ==
    /\ task = "audited" /\ ~deleted
    /\ sent' \in {sent, TRUE} /\ pubAck' \in {FALSE, sent'}
    /\ UNCHANGED <<task, counted, deleted>>
Crash ==
    /\ pubAck' = FALSE /\ UNCHANGED <<task, sent, counted, deleted>>
Apply ==
    /\ task = "audited" /\ pubAck /\ task' = "published"
    /\ counted' = TRUE /\ UNCHANGED <<sent, pubAck, deleted>>
Abort ==
    /\ task \in {"queued", "audited", "published"}
    /\ task' \in {"failed", "canceling"}
    /\ UNCHANGED <<sent, pubAck, counted, deleted>>
Delete ==
    /\ task \notin {"failed", "canceled"}
    /\ IF CommitFirst THEN counted ELSE counted \/ pubAck
    /\ deleted' = TRUE /\ UNCHANGED <<task, sent, pubAck, counted>>
Finalize ==
    /\ task \in {"canceling", "published"} /\ (~counted \/ deleted)
    /\ task' = IF task = "canceling" THEN "canceled" ELSE "succeeded"
    /\ UNCHANGED <<sent, pubAck, counted, deleted>>
Next == Plan \/ Publish \/ Crash \/ Apply \/ Abort \/ Delete \/ Finalize
Spec == Init /\ [][Next]_vars
DeleteAfterCount == deleted => (sent /\ counted)
=============================================================================
