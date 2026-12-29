----------------------- MODULE ReplicaAdmission ------------------------
\* rule-enhancements.md §3。catalog/directory.go，data/workflow/store.go。
\* 两副本、两代、一次换代。范围更新和后台领取分别线性化，省略实际作业和租约时长。
EXTENDS Naturals
CONSTANTS Fault, Mixed
Replicas == {1, 2}
VARIABLES gen, seen, writer, worker, failed
vars == <<gen, seen, writer, worker, failed>>
Capable(i) == ~Mixed \/ i = 2 \/ gen = 1
Init ==
    /\ gen = 1 /\ seen = [i \in Replicas |-> 0]
    /\ writer = 0 /\ worker = 0 /\ failed = FALSE

Replace ==
    /\ gen = 1 /\ gen' = 2 /\ worker' = 0 /\ writer' = 0
    /\ UNCHANGED <<seen, failed>>

Refresh(i) ==
    /\ seen' = [seen EXCEPT ![i] = IF Capable(i) THEN gen ELSE 0]
    /\ failed' = (failed \/ (~Capable(i) /\ Fault = "terminal" /\ worker = 0))
    /\ UNCHANGED <<gen, worker, writer>>

Sync(i) ==
    /\ seen[i] = gen \/ Fault = "scope"
    /\ writer' = i
    /\ UNCHANGED <<gen, seen, worker, failed>>

Exit(i) ==
    /\ seen' = [seen EXCEPT ![i] = 0]
    /\ UNCHANGED <<gen, writer, worker, failed>>

Claim(i) ==
    /\ worker = 0 /\ ~failed /\ seen[i] # 0 /\ Fault # "lost"
    /\ seen[i] = gen \/ Fault = "stale"
    /\ worker' = i
    /\ UNCHANGED <<gen, seen, writer, failed>>

Next == Replace \/ \E i \in Replicas : Refresh(i) \/ Exit(i) \/ Claim(i) \/ Sync(i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Claim(2))
TypeOK == gen \in 1..2 /\ seen \in [Replicas -> 0..2] /\ writer \in 0..2 /\ worker \in 0..2 /\ failed \in BOOLEAN
Compatible == ~failed /\ (writer = 0 \/ Capable(writer)) /\ (worker = 0 \/ Capable(worker))
Progress == (<>[](seen[2] = gen)) => <>[](worker # 0)
=========================================================================
