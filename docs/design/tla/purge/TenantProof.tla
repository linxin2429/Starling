-------------------------- MODULE TenantProof ---------------------------
\* 设计：p4-purge §5.2、5.6、7.3、8.1、12.2，p4-acceptance §7.3。
\* 契约：api/proto/iot/common/v1/purge.proto、iot/iam/v1/tenant_service.proto。
\* 冷静期撤回后不能启动，签发前须有完整零删除轮且先写证明。
\* 合并同轮前两阶段，仅留一批，同键可由前任与接管者各删一次。
\* 未决删除必须结清后才能完成本轮。实际删除、持久计数与回执独立。
\* 签发须有全轮零删除的显式证据，成功轮询持续时收齐回执的轮次应结束。
\* 不建模参与方身份、保留期、重开；回执交错见 PurgeStages。
EXTENDS Naturals
CONSTANTS CheckCooling, RequireZero
VARIABLES state, due, checked, withdrawn, round, phase, row, deleted, counted, proof
VARIABLES armed, verified, pulse, flight
core == <<state, due, checked, withdrawn, round, phase, row, deleted, counted, proof>>
evidence == <<armed, verified, pulse, flight>>
vars == <<core, evidence>>

Init ==
    /\ state = "active" /\ due = FALSE /\ checked = FALSE /\ withdrawn = FALSE
    /\ round = 0 /\ phase = "none" /\ row = TRUE
    /\ deleted = FALSE /\ counted = FALSE /\ proof = FALSE
    /\ armed = FALSE /\ verified = FALSE /\ pulse = FALSE
    /\ flight = "none"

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

NextRound(repeat) ==
    /\ phase = "reported" /\ (round = 1 \/ repeat) /\ round < 3
    /\ round' = round + 1 /\ phase' = "batch"
    \* 进入下一轮前可能有一笔迟到写入。
    /\ row' \in BOOLEAN /\ counted' = FALSE /\ deleted' = FALSE
    /\ UNCHANGED <<state, due, checked, withdrawn, proof>>

Decide(repeat) ==
    /\ phase = "reported" /\ round >= 2
    /\ (round = 3 \/ ~repeat \/ ~RequireZero)
    /\ phase' = IF RequireZero /\ repeat THEN "suspended" ELSE "iamCleared"
    /\ UNCHANGED <<state, due, checked, withdrawn, round, row, deleted, counted, proof>>

\* 对象写完后重试同键，最后由租户事务完成去标识和审计。
StoreProof ==
    /\ phase = "iamCleared" /\ ~proof
    /\ proof' = TRUE
    /\ UNCHANGED <<state, due, checked, withdrawn, round, phase, row, deleted, counted>>

Finalize ==
    /\ state = "purging" /\ proof /\ state' = "deleted"
    /\ UNCHANGED <<due, checked, withdrawn, round, phase, row, deleted, counted, proof>>

Common == Lifecycle \/ Poll \/ Withdraw \/ Start \/ StoreProof \/ Finalize

\* 原协议与计数不丢失的对照。
NextFor(canLose) ==
    /\ Common \/ DeleteBatch \/ SaveOrLose(canLose) \/ Report
       \/ NextRound(counted) \/ Decide(counted)
    /\ UNCHANGED evidence

Next == NextFor(TRUE)
Spec == Init /\ [][Next]_vars
\* 对照只排除删除已提交、计数丢失这一故障，保留轮间写入和第三轮挂起。
CountedSpec == Init /\ [][NextFor(FALSE)]_vars

\* 先持久化本轮可能删除的标记，再允许独立账号或外部存储删数据。
\* 标记未提交时不得删除。已提交但响应丢失或新执行器接管，只能读回。
Arm ==
    /\ phase = "batch" /\ row /\ ~armed
    /\ armed' = TRUE
    /\ UNCHANGED <<core, verified, pulse, flight>>

\* 登记许可后可以暂停在发送之前、服务端接收之后或退出。接管者可以重删，
\* 也可能先看见空目标，但不能凭此消除前任的许可。
Submit ==
    /\ phase = "batch" /\ row /\ armed /\ flight = "none"
    /\ flight' = "pending" /\ UNCHANGED <<core, armed, verified, pulse>>

LoseOwner ==
    /\ flight = "pending" /\ flight' = "unknown"
    /\ UNCHANGED <<core, armed, verified, pulse>>

\* 只有原请求已终结，或已核实发送者不能再发送且后端旧请求已排空，
\* 才能关闭对应许可。迟到删除按实际生效时的轮次记入 deleted。
Settle ==
    /\ flight # "none" /\ flight' = "none"
    /\ \E removed \in {FALSE, row} :
        /\ deleted' = (deleted \/ removed)
        /\ row' = (row /\ ~removed)
    /\ UNCHANGED <<state, due, checked, withdrawn, round, phase, counted, proof, armed, verified, pulse>>

\* 已登记后目标可能已由并发清理移走，即便实际没有删除也不出具证明。
Gone ==
    /\ phase = "batch" /\ row /\ armed /\ row' = FALSE
    /\ UNCHANGED <<state, due, checked, withdrawn, round, phase, deleted, counted, proof, evidence>>

Flush(fault) ==
    /\ SaveOrLose(TRUE)
    /\ armed' = IF fault = "reset" /\ phase' = "batch" THEN FALSE ELSE armed
    /\ UNCHANGED <<verified, pulse, flight>>

\* 旧参与方没有证明位，解码为假。回执持久后重投不改变其内容。
Send(mixed, fault) ==
    /\ Report
    /\ flight = "none" \/ (fault = "cross" /\ flight = "unknown")
    /\ verified' \in IF mixed THEN {FALSE, ~armed /\ ~counted} ELSE {~armed /\ ~counted}
    /\ UNCHANGED <<armed, pulse, flight>>

PollDecision(fault) ==
    /\ pulse' = ~pulse /\ UNCHANGED flight
    /\ LET repeat == counted \/ (fault # "missing" /\ ~verified)
       IN IF phase = "reported" /\ fault # "stall"
          THEN \/ NextRound(repeat) /\ armed' = FALSE /\ verified' = FALSE
               \/ Decide(repeat) /\ UNCHANGED <<armed, verified>>
          ELSE UNCHANGED <<core, armed, verified>>

Guarded(mixed, fault) ==
    \/ (Common \/ (DeleteBatch /\ (~row \/ armed))) /\ UNCHANGED evidence
    \/ Arm \/ Submit \/ LoseOwner \/ Settle \/ Gone
    \/ Flush(fault) \/ Send(mixed, fault) \/ PollDecision(fault)

VerifiedSpec == Init /\ [][Guarded(FALSE, "none")]_vars
RollingSpec == Init /\ [][Guarded(TRUE, "none")]_vars
ResetSpec == Init /\ [][Guarded(FALSE, "reset")]_vars
MissingSpec == Init /\ [][Guarded(TRUE, "missing")]_vars
StallSpec == Init /\ [][Guarded(FALSE, "stall")]_vars
CrossSpec == Init /\ [][Guarded(FALSE, "cross")]_vars

WithdrawalWins == withdrawn => round = 0
ProofEvidence ==
    /\ (state = "deleted" => proof)
    /\ (proof => (round >= 2 /\ ~counted /\ ~row /\ phase = "iamCleared"))

\* ADR-0067 第 6 项要求实际没有删到任何行。
FullZeroPass == proof => ~deleted
ExplicitZero == proof => verified
ClosedBeforeReport == phase = "reported" => flight = "none"
DecisionProgress ==
    ([]<>pulse /\ []<>(~pulse)) => ((phase = "reported") ~> (phase # "reported"))
=============================================================================
