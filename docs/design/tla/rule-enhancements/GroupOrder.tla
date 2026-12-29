---------------------------- MODULE GroupOrder ----------------------------
\* rule-streaming.md §5。拟扩展 services/rule/internal/data/workflow、services/alarm/internal/data/rule.go。
\* W1 真、W2 假。先到后到均可重投。W1 可超期，组成员在原动作复核前后可被替换。
\* 省略完整 IAM 代次、租约时间和信号网络接手（另见 SignalFence）。
EXTENDS Naturals, Sequences
CONSTANT Fault
Windows == {1,2}
VARIABLES ready, done, expired, active, signals, changed, permit
vars == <<ready, done, expired, active, signals, changed, permit>>
Init ==
    /\ ready = {} /\ done = {} /\ expired = FALSE /\ active = FALSE
    /\ signals = <<>> /\ changed = FALSE /\ permit = "none"

Deliver(i) ==
    /\ ready' = ready \cup {i}
    /\ UNCHANGED <<done, expired, active, signals, changed, permit>>

Expire ==
    /\ 1 \notin done /\ expired' = TRUE
    /\ UNCHANGED <<ready, done, active, signals, changed, permit>>

Apply(i) ==
    /\ i \notin done /\ (i \in ready \/ (i = 1 /\ expired))
    /\ i = 1 \/ 1 \in done \/ Fault = "unordered"
    /\ Fault # "lost"
    /\ done' = done \cup {i}
    /\ active' = (i = 1 /\ ~expired)
    /\ signals' = IF active' = active THEN signals ELSE Append(signals,i)
    /\ UNCHANGED <<ready, expired, changed, permit>>

Replace ==
    /\ changed' = TRUE
    /\ UNCHANGED <<ready, done, expired, active, signals, permit>>

Authorize ==
    /\ Len(signals) > 0 /\ permit = "none"
    /\ ~changed \/ Fault = "oldSet"
    /\ permit' = IF changed THEN "stale" ELSE "valid"
    /\ UNCHANGED <<ready, done, expired, active, signals, changed>>

Drain == \E i \in Windows : Apply(i)
Next == Expire \/ Replace \/ Authorize \/ Drain \/ \E i \in Windows : Deliver(i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Drain)
TypeOK ==
    /\ ready \subseteq Windows /\ done \subseteq Windows /\ signals \in Seq(Windows)
    /\ {expired, active, changed} \subseteq BOOLEAN /\ permit \in {"none","valid","stale"}
Ordered ==
    /\ (2 \in done => 1 \in done)
    /\ active = (done = {1} /\ ~expired)
    /\ signals = IF expired \/ done = {} THEN <<>> ELSE IF 2 \in done THEN <<1,2>> ELSE <<1>>
CurrentGroup == permit # "stale"
Drained == (2 \in ready /\ (1 \in ready \/ expired)) ~> (done = Windows)
=============================================================================
