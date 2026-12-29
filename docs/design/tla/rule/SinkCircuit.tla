---------------------------- MODULE SinkCircuit ---------------------------
\* rule-sink.md §7.2。services/rule/internal/biz/sink/circuit.go。
\* 同一修订同时最多一个有效探测；过期探测迟到不能替当前探测恢复服务。
\* 从达到连续故障阈值开始，只取两次尝试，省略逐次退避、限速恢复与手工复位。
EXTENDS Naturals, FiniteSets
CONSTANTS Fault, a, b
Attempts == {a, b}
VARIABLES phase, started, owners, stale
vars == <<phase, started, owners, stale>>

Init ==
    /\ phase = "open" /\ started = {} /\ owners = {} /\ stale = FALSE

Claim(id) ==
    /\ id \notin started
    /\ phase = "open" \/ (phase = "half" /\ Fault = "noLock")
    /\ phase' = "half"
    /\ started' = started \cup {id} /\ owners' = owners \cup {id}
    /\ UNCHANGED stale

LoseLease ==
    /\ phase = "half"
    /\ phase' = "open" /\ owners' = {}
    /\ UNCHANGED <<started, stale>>

Healthy(id) ==
    /\ phase = "half" /\ id \in started
    /\ id \in owners \/ Fault = "noProbeID"
    /\ phase' = "closed" /\ owners' = {}
    /\ stale' = (stale \/ id \notin owners)
    /\ UNCHANGED started

Next ==
    \/ LoseLease
    \/ \E id \in Attempts : Claim(id) \/ Healthy(id)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ phase \in {"open", "half", "closed"}
    /\ started \subseteq Attempts /\ owners \subseteq started /\ stale \in BOOLEAN
CurrentProbe == Cardinality(owners) <= 1 /\ ~stale
=============================================================================
