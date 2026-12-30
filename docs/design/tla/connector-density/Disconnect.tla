----------------------------- MODULE Disconnect ------------------------------
\* connector §6.3，按需写者和同步控制包竞争同一写锁。
\* 编码阶段不持写锁。发送 DISCONNECT 后，回调可能在 Stop 之前被抢占。
EXTENDS Naturals, Sequences
CONSTANT Fault
Senders == {"publish","ack","disconnect"}
VARIABLES waiting, wire, terminal, stopped
v == <<waiting,wire,terminal,stopped>>
Init == /\ waiting = Senders /\ wire = <<>> /\ terminal = FALSE /\ stopped = FALSE
Send(i) ==
    /\ i \in waiting /\ ~terminal /\ ~stopped
    /\ waiting' = waiting \ {i} /\ wire' = Append(wire,i)
    /\ terminal' = (i = "disconnect" /\ Fault # "late")
    /\ UNCHANGED stopped
Stop == /\ ~stopped /\ stopped' = TRUE
        /\ waiting' = IF Fault = "leak" THEN waiting ELSE {}
        /\ UNCHANGED <<wire,terminal>>
Spec == Init /\ [][(\E i \in Senders : Send(i)) \/ Stop]_v /\ WF_v(Stop)
Last == \A i \in 1..Len(wire) : wire[i] = "disconnect" => i = Len(wire)
Cleanup == terminal ~> (stopped /\ waiting = {})
=============================================================================
