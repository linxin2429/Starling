------------------------------- MODULE Drain ---------------------------------
\* connector §6.13，session.Drain、connevent.SetNodes 和回收者。
\* 两台设备可被接管，发布超时可先于或晚于持久化，确认任意顺序。
\* 高速摘流与续约在同一锁内改额度。省略令牌数、挂钟、跨槽迟到写及丢写。
EXTENDS Naturals
CONSTANT Fault
D == {1,2}
VARIABLES phase, stage, rows, fresh, persisted, acked, fast
v == <<phase,stage,rows,fresh,persisted,acked,fast>>
Init == /\ phase = "live" /\ stage = [i \in D |-> "open"]
        /\ rows = [i \in D |-> "old"] /\ fresh = {} /\ fast = FALSE
        /\ persisted = {} /\ acked = {}
Start == /\ phase = "live" /\ phase' = "draining" /\ fast' = TRUE
         /\ UNCHANGED <<stage,rows,fresh,persisted,acked>>
Renew == /\ fast' = (fast /\ Fault # "reset")
         /\ UNCHANGED <<phase,stage,rows,fresh,persisted,acked>>
Active == phase \in {"draining","recovering"}
Update(i,next) == stage' = [stage EXCEPT ![i] = next]
Handover(i) ==
   /\ i \notin fresh /\ rows' = [rows EXCEPT ![i] = "new"]
   /\ fresh' = fresh \cup {i} /\ UNCHANGED <<phase,stage,persisted,acked,fast>>
Begin(i) ==
   /\ Active /\ stage[i] \in {"open","retry"}
   /\ Update(i,"sent") /\ UNCHANGED <<phase,rows,fresh,persisted,acked,fast>>
Store(i) ==
   /\ Active /\ stage[i] = "sent" /\ persisted' = persisted \cup {i}
   /\ UNCHANGED <<phase,stage,rows,fresh,acked,fast>>
Timeout(i) ==
   /\ Active /\ stage[i] = "sent"
   /\ Update(i, IF Fault = "timeout" THEN "confirmed" ELSE "retry")
   /\ UNCHANGED <<phase,rows,fresh,persisted,acked,fast>>
Confirm(i) ==
   /\ Active /\ stage[i] = "sent" /\ i \in persisted
   /\ acked' = acked \cup {i} /\ Update(i,"confirmed")
   /\ UNCHANGED <<phase,rows,fresh,persisted,fast>>
Release(i) ==
   /\ Active /\ stage[i] = "confirmed" /\ Update(i,"done")
   /\ rows' = IF rows[i] = "old" \/ Fault = "blind" THEN [rows EXCEPT ![i] = "empty"] ELSE rows
   /\ UNCHANGED <<phase,fresh,persisted,acked,fast>>
\* 崩溃后按所有权重新核对，不能依赖已死亡进程的应答或速率。
Crash ==
   /\ phase # "withdrawn" /\ fast' = FALSE
   /\ phase' = "recovering" /\ stage' = [i \in D |-> IF rows[i] = "old" THEN "open" ELSE "done"]
   /\ acked' = {} /\ UNCHANGED <<rows,fresh,persisted>>
Withdraw ==
   /\ phase = "draining"
   /\ \A i \in D : stage[i] = "done" \/ (Fault = "early" /\ stage[i] = "confirmed")
   /\ phase' = "withdrawn" /\ UNCHANGED <<stage,rows,fresh,persisted,acked,fast>>
Step(i) == Handover(i) \/ Begin(i) \/ Store(i) \/ Timeout(i) \/ Confirm(i) \/ Release(i)
Next == Start \/ Renew \/ Crash \/ Withdraw \/ (\E i \in D : Step(i))
Deadline == phase = "draining" /\ Fault # "wait" /\ Crash
Spec == Init /\ [][Next]_v /\ WF_v(Deadline) /\ WF_v(Withdraw)
Owned == \A i \in fresh : rows[i] = "new"
Confirmed == \A i \in D : stage[i] = "confirmed" => i \in acked
Clean == phase = "withdrawn" => (\A i \in D : stage[i] = "done" /\ rows[i] # "old")
Rate == phase = "draining" => fast
Exit == (phase = "draining") ~> (phase # "draining")
=============================================================================
