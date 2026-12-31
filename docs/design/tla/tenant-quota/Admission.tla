----------------------------- MODULE Admission ------------------------------
\* p4-quota §6.1～6.2。services/rule/internal/data 的新建规则与订阅。
\* 同租户同一资源余量为一。锁住后另起语句计数。略去已过滤的受管行、其他租户与限额调整。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES pc, rows, owner, snapshot, failed
vars == <<pc, rows, owner, snapshot, failed>>
Ids == {1, 2}
Init == /\ pc = [i \in Ids |-> "begin"] /\ rows = {} /\ owner = 0
        /\ snapshot = [i \in Ids |-> {}] /\ failed = {}

Begin(i) == /\ pc[i] = "begin"
            /\ pc' = [pc EXCEPT ![i] = IF i \in rows THEN "done" ELSE "wait"]
            /\ snapshot' = [snapshot EXCEPT ![i] = rows]
            /\ UNCHANGED <<owner, rows, failed>>

Count(i) ==
    LET view == IF Fault = "snapshot" THEN snapshot[i] ELSE rows
    IN  /\ pc[i] = "wait" /\ owner = 0
        /\ pc' = [pc EXCEPT ![i] = IF view = {} THEN "write" ELSE "done"]
        /\ owner' = IF view = {} /\ Fault # "unlocked" THEN i ELSE 0
        /\ UNCHANGED <<rows, snapshot, failed>>

Finish(i) ==
    /\ pc[i] = "write" /\ owner' = 0
    /\ UNCHANGED snapshot
    /\ \/ /\ pc' = [pc EXCEPT ![i] = "done"]
          /\ rows' = rows \cup {i} /\ UNCHANGED failed
       \/ /\ i \notin failed
          /\ failed' = failed \cup {i}
          /\ pc' = [pc EXCEPT ![i] = IF Fault = "lost" THEN "lost" ELSE "begin"]
          /\ rows' \in {rows, rows \cup {i}}

Step(i) == Begin(i) \/ Count(i) \/ Finish(i)
Spec == Init /\ [][\E i \in Ids : Step(i)]_vars /\ \A i \in Ids : WF_vars(Step(i))
WithinQuota == Cardinality(rows) <= 1
Settled == <>(rows # {} /\ \A i \in Ids : pc[i] = "done")
=============================================================================
