---------------------------- MODULE ProcessorGate ----------------------------
\* processor §7.1–7.2，data-plane §16.1；services/processor/internal/biz/gate.go、
\* pkg/mq/{queue,consumer}.go。任一暂停原因有效时保持暂停，恢复后释放本地保留项。
\* 取两个作用范围不同的流熔断器，省略退避长短、阈值计数与消费者退出后服务端重投。
EXTENDS Naturals

CONSTANT Fault
Breakers == {"events", "script"}
Consumers == {"uplink", "retry", "timer"}
Affected(b) == IF b = "events" THEN Consumers ELSE {"uplink"}

\* 0 关闭，1 打开，2..4 半开且已有 0..2 次连续成功。
VARIABLES phase, paused, held
vars == <<phase, paused, held>>
Init ==
    /\ phase = [b \in Breakers |-> 0]
    /\ paused = {} /\ held = {}

Trip(b) ==
    /\ phase[b] # 1
    /\ phase' = [phase EXCEPT ![b] = 1]
    /\ paused' = paused \cup Affected(b)
    /\ UNCHANGED held

Probe(b) ==
    /\ phase[b] \in 1..3
    /\ phase' = [phase EXCEPT ![b] = @ + 1]
    /\ UNCHANGED <<paused, held>>

Close(b) ==
    /\ phase[b] = 4
    /\ phase' = [phase EXCEPT ![b] = 0]
    /\ paused' = {c \in paused : c \notin Affected(b) \/
           (Fault # "earlyResume" /\ \E d \in Breakers \ {b} : phase[d] # 0 /\ c \in Affected(d))}
    /\ UNCHANGED held

Hold(c) ==
    /\ c \in paused /\ c \notin held
    /\ held' = held \cup {c}
    /\ UNCHANGED <<phase, paused>>

Resume(c) ==
    /\ c \notin paused /\ c \in held /\ Fault # "noWake"
    /\ held' = held \ {c}
    /\ UNCHANGED <<phase, paused>>

Next ==
    \/ \E b \in Breakers : Trip(b) \/ Probe(b) \/ Close(b)
    \/ \E c \in Consumers : Hold(c) \/ Resume(c)
Spec == Init /\ [][Next]_vars /\ (\A c \in Consumers : WF_vars(Resume(c)))

TypeOK == phase \in [Breakers -> 0..4] /\ paused \subseteq Consumers /\ held \subseteq Consumers
AllReasons == paused = UNION {Affected(b) : b \in {d \in Breakers : phase[d] # 0}}
ReleaseHeld == \A c \in Consumers : (<>[](c \notin paused)) => (<>([](c \notin held)))
==============================================================================
