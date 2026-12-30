--------------------------- MODULE Payload ----------------------------------
\* connector §6.11，mochi deliverToClient、WritePacket 和 PUBACK。
\* 两个独立下行，节点容量只够一份。省略编码、广播共享和操作系统缓冲。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
Ids == {1,2}
VARIABLES phase, pending, held, failed, bad
v == <<phase,pending,held,failed,bad>>
Init == /\ phase = [i \in Ids |-> "new"] /\ pending = {} /\ held = {}
        /\ failed = {} /\ bad = FALSE
Refs == pending \cup {i \in Ids: phase[i] \in {"queue","writing","interrupted"}}
Enter(i) ==
    /\ phase[i] = "new" /\ (held = {} \/ Fault = "limit")
    /\ phase' = [phase EXCEPT ![i] = "queue"] /\ held' = held \cup {i}
    /\ pending' = pending \cup {i} /\ UNCHANGED <<failed,bad>>
Begin(i) ==
    /\ phase[i] = "queue" /\ phase' = [phase EXCEPT ![i] = "writing"]
    /\ UNCHANGED <<pending,held,failed,bad>>
Ack(i) ==
    /\ i \in pending /\ phase[i] \in {"writing","written"}
    /\ pending' = pending \ {i}
    /\ held' = IF phase[i] = "written" \/ Fault = "fastAck" THEN held \ {i} ELSE held
    /\ UNCHANGED <<phase,failed,bad>>
Finish(i) ==
    /\ phase[i] = "writing" /\ phase' = [phase EXCEPT ![i] = "written"]
    /\ held' = IF i \notin pending \/ Fault = "earlyWrite" THEN held \ {i} ELSE held
    /\ UNCHANGED <<pending,failed,bad>>
ShortWrite(i) ==
    /\ phase[i] \in {"writing","interrupted"}
    /\ phase' = [phase EXCEPT ![i] = "closed"] /\ failed' = failed \cup {i}
    /\ held' = held \ {i} /\ pending' = pending \ {i} /\ UNCHANGED bad
Control(i) ==
    /\ phase[i] \notin {"writing","interrupted"} /\ (phase[i] # "closed" \/ Fault = "unchecked")
    /\ bad' = (bad \/ i \in failed) /\ UNCHANGED <<phase,pending,held,failed>>
Close(i) ==
    /\ phase[i] \in {"queue","writing","written"}
    /\ phase' = [phase EXCEPT ![i] = IF @ = "writing" THEN "interrupted" ELSE "closed"]
    /\ held' = IF phase[i] = "writing" THEN held ELSE held \ {i}
    /\ pending' = pending \ {i} /\ UNCHANGED <<failed,bad>>
Step(i) == Enter(i) \/ Begin(i) \/ Ack(i) \/ Finish(i) \/ ShortWrite(i) \/ Control(i) \/ Close(i)
Deadline(i) == Fault # "renew" /\ ShortWrite(i)
Spec == Init /\ [][\E i \in Ids : Step(i)]_v /\ \A i \in Ids : WF_v(Deadline(i))
Budget == Cardinality(Refs) <= 1
Coverage == held = Refs
Terminal == ~bad
WritesEnd == \A i \in Ids : (phase[i] = "writing") ~> (phase[i] \in {"written","closed"})
=============================================================================
