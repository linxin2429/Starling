-------------------------- MODULE TenantProof ---------------------------
\* 设计：p4-purge §5.2、5.6、7.3、8.1、12.2，p4-acceptance §7.3。
\* 契约：api/proto/iot/common/v1/purge.proto、iot/iam/v1/tenant_service.proto。
\* 冷静期撤回后不能启动，签发前须有完整零删除轮且先写证明。
\* 合并同轮前两阶段，仅留一批，独立记录实际删除事实与持久计数。
\* 不建模参与方身份、保留期、重开；回执交错见 PurgeStages。
EXTENDS Naturals
CONSTANTS CheckCooling, RequireZero
VARIABLES state, due, checked, withdrawn, round, phase, row, deleted, counted, proof
vars == <<state, due, checked, withdrawn, round, phase, row, deleted, counted, proof>>

Init ==
    /\ state = "active" /\ due = FALSE /\ checked = FALSE /\ withdrawn = FALSE
    /\ round = 0 /\ phase = "none" /\ row = TRUE
    /\ deleted = FALSE /\ counted = FALSE /\ proof = FALSE

Lifecycle ==
    /\ state \in {"active", "disabled"} /\ ~withdrawn
    /\ state' = IF state = "active" THEN "disabled" ELSE "cooling"
    /\ UNCHANGED <<due, checked, withdrawn, round, phase, row, deleted, counted, proof>>

Poll ==
    /\ state = "cooling" /\ ~checked
    /\ due' = TRUE
    /\ checked' = due
    /\ UNCHANGED <<state, withdrawn, round, phase, row, deleted, counted, proof>>

Withdraw ==
    /\ state = "cooling"
    /\ state' = "disabled" /\ withdrawn' = TRUE /\ due' = FALSE
    /\ UNCHANGED <<checked, round, phase, row, deleted, counted, proof>>

Start ==
    /\ checked /\ round = 0
    /\ CheckCooling => (state = "cooling" /\ due)
    /\ state' = "purging" /\ round' = 1 /\ phase' = "batch"
    /\ UNCHANGED <<due, checked, withdrawn, row, deleted, counted, proof>>

DeleteBatch ==
    /\ phase = "batch"
    /\ phase' = IF row THEN "pendingCount" ELSE "verify"
    /\ deleted' = (deleted \/ row)
    /\ row' = FALSE
    /\ UNCHANGED <<state, due, checked, withdrawn, round, counted, proof>>

\* 批次已提交。计数事务未生效或进程先退出时，重新扫描同一批。
SaveOrLose(canLose) ==
    /\ phase = "pendingCount"
    /\ phase' \in IF canLose THEN {"batch", "verify"} ELSE {"verify"}
    /\ counted' = (phase' = "verify")
    /\ UNCHANGED <<state, due, checked, withdrawn, round, row, deleted, proof>>

Report ==
    /\ phase = "verify" /\ ~row
    /\ phase' = "reported"
    /\ UNCHANGED <<state, due, checked, withdrawn, round, row, deleted, counted, proof>>

NextRound ==
    /\ phase = "reported" /\ (round = 1 \/ counted) /\ round < 3
    /\ round' = round + 1 /\ phase' = "batch"
    \* 进入下一轮前可能有一笔迟到写入。
    /\ row' \in BOOLEAN /\ counted' = FALSE /\ deleted' = FALSE
    /\ UNCHANGED <<state, due, checked, withdrawn, proof>>

Decide ==
    /\ phase = "reported" /\ round >= 2
    /\ (round = 3 \/ ~counted \/ ~RequireZero)
    /\ phase' = IF RequireZero /\ counted THEN "suspended" ELSE "iamCleared"
    /\ UNCHANGED <<state, due, checked, withdrawn, round, row, deleted, counted, proof>>

\* 对象写完后重试同键，最后由租户事务完成去标识和审计。
StoreProof ==
    /\ phase = "iamCleared" /\ ~proof
    /\ proof' = TRUE
    /\ UNCHANGED <<state, due, checked, withdrawn, round, phase, row, deleted, counted>>

Finalize ==
    /\ state = "purging" /\ proof /\ state' = "deleted"
    /\ UNCHANGED <<due, checked, withdrawn, round, phase, row, deleted, counted, proof>>

NextFor(canLose) ==
    Lifecycle \/ Poll \/ Withdraw \/ Start \/ DeleteBatch \/ SaveOrLose(canLose)
    \/ Report \/ NextRound \/ Decide \/ StoreProof \/ Finalize

Next == NextFor(TRUE)
Spec == Init /\ [][Next]_vars
\* 对照只排除删除已提交、计数丢失这一故障，保留轮间写入和第三轮挂起。
CountedSpec == Init /\ [][NextFor(FALSE)]_vars

WithdrawalWins == withdrawn => round = 0
ProofEvidence ==
    /\ (state = "deleted" => proof)
    /\ (proof => (round >= 2 /\ ~counted /\ ~row /\ phase = "iamCleared"))

\* ADR-0067 第 6 项要求实际没有删到任何行。
FullZeroPass == proof => ~deleted
=============================================================================
