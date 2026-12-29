------------------------------ MODULE UsageDay ------------------------------
\* p4-quota.md §8.1、§8.3、§9.1～9.3、§10.2。对应 services/processor/internal/biz/ingest.go
\* 的计数扩展与 services/data/server/leader.go 的 usage-sample.data（设计阶段）。
\* 绝对累计不能被旧请求覆盖。检查日末重读能否收齐成功写回的消息与拒绝。
\* 单租户、一个写者、一个 UTC 日，不含 Valkey 丢键后的部分恢复与多日聚合。
EXTENDS Naturals
CONSTANT GuardFlush
VARIABLES remote, highest, phase, sample
vars == <<remote, highest, phase, sample>>
\* 零点前先后形成这四次快照。下标是消息与拒绝之和，刷新请求可任意重放。
Msgs(f) == IF f < 2 THEN f ELSE 2
Rejected(f) == IF f = 3 THEN 1 ELSE 0
Init == remote = 0 /\ highest = 0 /\ phase = "open" /\ sample = 0

Flush(f) ==
    /\ phase \in {"open", "closing"}
    /\ remote' = IF GuardFlush /\ f < remote THEN remote ELSE f
    /\ highest' = IF f < highest THEN highest ELSE f
    /\ UNCHANGED <<phase, sample>>
Boundary ==
    /\ phase = "open" /\ phase' = "closing"
    /\ sample' = remote
    /\ UNCHANGED <<remote, highest>>
Max(a, b) == IF a >= b THEN a ELSE b
ReadAgain(finish, byColumn) ==
    /\ phase = "closing"
    /\ sample' = IF byColumn
                 THEN Max(Msgs(remote), Msgs(sample)) + Max(Rejected(remote), Rejected(sample))
                 ELSE IF Msgs(remote) > Msgs(sample) THEN remote ELSE sample
    /\ phase' = IF finish THEN "settled" ELSE phase
    /\ UNCHANGED <<remote, highest>>
Expire ==
    /\ phase = "closing" /\ phase' = "incomplete"
    /\ UNCHANGED <<remote, highest, sample>>
Other(byColumn) == Expire \/ ReadAgain(FALSE, byColumn) \/ ReadAgain(TRUE, byColumn)
                   \/ (\E f \in 0..3 : Flush(f))
Next == Boundary \/ Other(FALSE)
Spec == Init /\ [][Next]_vars
\* 仍允许跨零点后迟到，快照编号由逐列取大的消息数和拒绝数还原。
ColumnNext == Boundary \/ Other(TRUE)
ColumnSpec == Init /\ [][ColumnNext]_vars
\* 对照组中，第三条事件的累计已在首轮采样之前写回。旧快照仍可在采样后重放。
TimelyNext == (highest = 3 /\ Boundary) \/ Other(FALSE)
TimelySpec == Init /\ [][TimelyNext]_vars

AbsoluteUsage == remote = highest /\ (phase = "settled" => Msgs(sample) = Msgs(highest))
SettledRejects == phase = "settled" => Rejected(sample) = Rejected(highest)
=============================================================================
