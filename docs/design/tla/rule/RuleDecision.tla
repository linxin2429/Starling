--------------------------- MODULE RuleDecision ---------------------------
\* rule.md §6.5，rule-runtime.md §8.2～8.4。services/rule/internal/data/workflow/{decision,state}.go。
\* 两个输入各使同一计数加一，均产生两条动作。重复提交不应多加，并发写不能丢失。
\* 同一状态代内的投影不倒退。忽略权限、容量、过期和只读过滤，故障不会删除 PG。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
Keys == {1, 2}
Workers == {1, 2}
Branches == {1, 2}
Idle == [key |-> 0, rev |-> 0]
VARIABLES tx, pg, inbox, intents, ack, cache, regressed
vars == <<tx, pg, inbox, intents, ack, cache, regressed>>

Init ==
    /\ tx = [w \in Workers |-> Idle]
    /\ pg = 0 /\ inbox = {} /\ intents = {} /\ ack = {}
    /\ cache = 0 /\ regressed = FALSE

Receive(w, k, r) ==
    /\ tx[w] = Idle
    /\ r = pg \/ (cache > 0 /\ r = cache)
    /\ tx' = [tx EXCEPT ![w] = [key |-> k, rev |-> r]]
    /\ UNCHANGED <<pg, inbox, intents, ack, cache, regressed>>

\* 未提交崩溃、冲突回滚和提交未生效的超时都清空本地计算。
Lose(w) ==
    /\ tx' = [tx EXCEPT ![w] = Idle]
    /\ UNCHANGED <<pg, inbox, intents, ack, cache, regressed>>

\* 生效但应答丢失时，也只保留已提交数据。下一次重投和查证走相同业务键。
Commit(w) ==
    LET k == tx[w].key IN
    /\ k \in Keys
    /\ k \notin inbox \/ Fault = "noInbox"
    /\ pg = tx[w].rev \/ Fault = "noRevision"
    /\ pg' = tx[w].rev + 1
    /\ inbox' = inbox \cup {k}
    /\ intents' = intents \cup ({k} \X Branches)
    /\ tx' = [tx EXCEPT ![w] = Idle]
    /\ UNCHANGED <<ack, cache, regressed>>

Confirm(k) ==
    /\ k \in inbox \/ (Fault = "earlyAck" /\ \E w \in Workers : tx[w].key = k)
    /\ ack' = ack \cup {k}
    /\ UNCHANGED <<tx, pg, inbox, intents, cache, regressed>>

\* 投影允许不同提交顺序、重复、丢失，键逐出后旧值可先到达。
Project(r) ==
    /\ r >= cache \/ Fault = "noCAS"
    /\ cache' = r
    /\ regressed' = (regressed \/ r < cache)
    /\ UNCHANGED <<tx, pg, inbox, intents, ack>>

Evict ==
    /\ cache' = 0
    /\ UNCHANGED <<tx, pg, inbox, intents, ack, regressed>>

Next ==
    \/ \E w \in Workers :
        \/ \E k \in Keys, r \in 0..pg : Receive(w, k, r)
        \/ Lose(w) \/ Commit(w)
    \/ \E k \in Keys : Confirm(k)
    \/ \E r \in 1..pg : Project(r)
    \/ Evict

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ tx \in [Workers -> [key: 0..2, rev: 0..2]]
    /\ pg \in Nat /\ cache \in Nat /\ regressed \in BOOLEAN
    /\ inbox \subseteq Keys /\ ack \subseteq Keys /\ intents \subseteq (Keys \X Branches)
ExactlyOneUpdate == pg = Cardinality(inbox)
AckHasBothBranches == (ack \X Branches) \subseteq intents
ProjectionOrdered == ~regressed
=============================================================================
