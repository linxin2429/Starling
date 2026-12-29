------------------------------ MODULE BatchJob ------------------------------
\* p4-jobs.md §4、§5.2～5.8、§5.14、§6.4。对应 services/command/internal/biz/job（设计阶段）。
\* 单任务两台设备，至多两次尝试。每次尝试结算至多一次，暂停后不新占用，在途不超过一。
\* 强制取消后，持续可运行的清理事务最终收尾。省略指令表、网关、分片、毫秒级退避。
EXTENDS Naturals, FiniteSets
CONSTANTS Recheck, MatchAttempt, Sweep
VARIABLES job, state, candidate, attempt, archive, count, failures, bad, sweepReady
jobVars == <<job, state, candidate, attempt, archive, count, failures, bad>>
vars == <<jobVars, sweepReady>>
D == {1, 2}
Active == {"sending", "sent"}
Done == {"ok", "failed", "canceled"}
Busy == {d \in D : state[d] \in Active}

Init ==
    /\ sweepReady = TRUE
    /\ job = "expanding"
    /\ state = [d \in D |-> "absent"]
    /\ candidate = {}
    /\ attempt = [d \in D |-> 0]
    /\ archive = {}
    /\ count = 0
    /\ failures = {}
    /\ bad = FALSE

\* 游标和行同一事务，一个设备一页。游标恢复后跳过已提交行。
Expand(d) ==
    /\ job = "expanding" /\ state[d] = "absent"
    /\ d = 1 \/ state[1] # "absent"
    /\ state' = [state EXCEPT ![d] = "ready"]
    /\ job' = IF d = 2 THEN "running" ELSE job
    /\ UNCHANGED <<candidate, attempt, archive, count, failures, bad>>

\* 两个主可以同时看见空名额。退出丢弃未提交的候选，不动数据库。
Read(d) ==
    /\ job = "running" /\ state[d] = "ready" /\ Busy = {}
    /\ candidate' = candidate \cup {d}
    /\ UNCHANGED <<job, state, attempt, archive, count, failures, bad>>
Crash ==
    /\ candidate # {} /\ candidate' = {}
    /\ UNCHANGED <<job, state, attempt, archive, count, failures, bad>>

\* 两台设备、不分阶段，最少样本一台、阈值 50%。本轮任一失败都达到阈值。
Claim(d) ==
    /\ d \in candidate /\ state[d] = "ready"
    /\ ~Recheck \/ (job = "running" /\ Busy = {} /\ failures = {})
    /\ state' = [state EXCEPT ![d] = "sending"]
    /\ attempt' = [attempt EXCEPT ![d] = @ + 1]
    /\ candidate' = IF Recheck THEN {} ELSE candidate \ {d}
    /\ bad' = (bad \/ job # "running" \/ failures # {})
    /\ UNCHANGED <<job, archive, count, failures>>

\* 租约到期重做沿用同一编号。设备结果可先于本次发送记录落库。
Written(d) ==
    /\ state[d] = "sending"
    /\ state' = [state EXCEPT ![d] = "sent"]
    /\ UNCHANGED <<job, candidate, attempt, archive, count, failures, bad>>

\* 已发出的回报可以任意次重放。结果中的尝试编号存在，只有当前尝试能新建归档。
Settle(d, a, result) ==
    /\ a \in 1..attempt[d] /\ state[d] \in Active
    /\ ~MatchAttempt \/ attempt[d] = a
    /\ state' = [state EXCEPT ![d] =
          IF result = "failed" /\ attempt[d] < 2 /\ job \in {"running", "paused"}
          THEN "ready" ELSE result]
    /\ archive' = archive \cup {<<d, a>>}
    /\ count' = count + 1
    /\ failures' = IF result = "failed" THEN failures \cup {d} ELSE failures \ {d}
    /\ UNCHANGED <<job, candidate, attempt, bad>>

Pause ==
    /\ job = "running" /\ job' = "paused"
    /\ UNCHANGED <<state, candidate, attempt, archive, count, failures, bad>>
Resume ==
    /\ job = "paused" /\ job' = "running" /\ failures' = {}
    /\ candidate' = {}
    /\ UNCHANGED <<state, attempt, archive, count, bad>>
Cancel ==
    /\ job \in {"running", "paused", "draining"}
    /\ job' \in {"draining", "forcing"}
    /\ UNCHANGED <<state, candidate, attempt, archive, count, failures, bad>>

\* 普通取消等在途结束或租约过期，强制取消也收回在途。保留已提交的终态。
Clean ==
    /\ sweepReady /\ job \in {"forcing", "draining"}
    /\ Sweep
    /\ \E d \in D :
          /\ state[d] \notin Done /\ (job = "forcing" \/ state[d] # "sent")
          /\ state' = [state EXCEPT ![d] = "canceled"]
    /\ UNCHANGED <<job, candidate, attempt, archive, count, failures, bad>>
Close ==
    /\ sweepReady /\ job \in {"running", "draining", "forcing"}
    /\ \A d \in D : state[d] \in Done
    /\ job' = IF job = "running" THEN "complete" ELSE "canceled"
    /\ UNCHANGED <<state, candidate, attempt, archive, count, failures, bad>>
JobStep ==
    \/ Crash \/ Pause \/ Resume \/ Cancel \/ Clean \/ Close
    \/ \E d \in D :
        \/ Expand(d) \/ Read(d) \/ Claim(d) \/ Written(d)
        \/ \E a \in 1..2, r \in {"ok", "failed"} : Settle(d, a, r)
\* 清扫循环失去租约、扫描或提交失败时可一直停留在不可用状态，业务回报仍可能到达。
Next ==
    \/ JobStep /\ UNCHANGED sweepReady
    \/ sweepReady' = ~sweepReady /\ UNCHANGED jobVars
Spec == Init /\ [][Next]_vars /\ WF_jobVars(Clean) /\ WF_jobVars(Close)

Admission == ~bad /\ Cardinality(Busy) <= 1
OneResult == Cardinality(archive) = count
ForcedCancelFinishes == (<>[]sweepReady) => ((job = "forcing") ~> (job = "canceled"))
=============================================================================
