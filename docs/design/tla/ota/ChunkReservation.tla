--------------------------- MODULE ChunkReservation ---------------------------
\* ota.md §6.7、§16。对应 services/ota/internal/biz/chunk（设计阶段）、pkg/ratelimit/local.go。
\* 两个同租户、同连接分片逐桶竞争。任一桶拒绝时，之前的预约都要归还，不能归还别人的。
\* 每片一个 64 KiB 单位，取同一等待预算内的剩余额度。省略浮点换算、补充速率与缓存。
EXTENDS Integers, FiniteSets
CONSTANT Refund
VARIABLES stage, held, free
vars == <<stage, held, free>>
R == {1, 2}
Buckets == 1..3
Capacity == <<2, 2, 1>>
Init ==
    /\ stage = [r \in R |-> "request"]
    /\ held = [r \in R |-> 0]
    /\ free = Capacity
Reserve(r) ==
    /\ stage[r] = "request"
    /\ LET b == held[r] + 1 IN
        IF free[b] > 0
        THEN /\ free' = [free EXCEPT ![b] = @ - 1]
             /\ held' = [held EXCEPT ![r] = b]
             /\ stage' = [stage EXCEPT ![r] = IF b = 3 THEN "allowed" ELSE @]
        ELSE /\ stage' = [stage EXCEPT ![r] = "cancel"]
             /\ UNCHANGED <<held, free>>
Cancel(r) ==
    /\ stage[r] = "cancel"
    /\ IF held[r] > 0
       THEN /\ held' = [held EXCEPT ![r] = @ - 1]
            /\ free' = IF Refund THEN [free EXCEPT ![held[r]] = @ + 1] ELSE free
            /\ UNCHANGED stage
       ELSE /\ stage' = [stage EXCEPT ![r] = "rejected"]
            /\ UNCHANGED <<held, free>>
Next == \E r \in R : Reserve(r) \/ Cancel(r)
Spec == Init /\ [][Next]_vars
ChargedOnce ==
    /\ \A b \in Buckets : free[b] + Cardinality({r \in R : held[r] >= b}) = Capacity[b]
    /\ \A r \in R : (stage[r] = "allowed" => held[r] = 3)
                    /\ (stage[r] = "rejected" => held[r] = 0)
=============================================================================
