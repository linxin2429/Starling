---------------------------- MODULE SendLease -----------------------------
\* notify §6.5、6.8、7.2、13.1，services/notify/internal/biz/dispatch/{material,progress}.go。
\* 两个出口执行槽，三代工作租约，自动次数收紧到两次。略去网络载荷、人工补偿及费用金额。
\* 每代至多授予一次，旧代不得扣费。无未受理证明时，失联绝不能导致第二次真实受理。
EXTENDS Naturals, Sequences
CONSTANTS CompareLease, RetryUnknown
Workers == {1, 2}
VARIABLES generation, status, charges, accepted, result, offers, slot
vars == <<generation, status, charges, accepted, result, offers, slot>>
Init ==
    /\ generation = 1 /\ status = "leased" /\ charges = <<>>
    /\ accepted = 0 /\ result = "none"
    /\ offers = [w \in Workers |-> 0] /\ slot = 0

Offer(w) ==
    /\ status = "leased" /\ offers' = [offers EXCEPT ![w] = generation]
    /\ UNCHANGED <<generation, status, charges, accepted, result, slot>>

\* Arm 事务提交前中断可重试，提交后丢响应可直接失联。落库的扣费记录保留授予时的工作代。
Arm(w) ==
    /\ offers[w] # 0 /\ Len(charges) < 2
    /\ status \in {"leased", "sending"}
    /\ (~CompareLease \/ (status = "leased" /\ offers[w] = generation))
    /\ charges' = Append(charges, <<offers[w], generation>>)
    /\ status' = "sending" /\ slot' = w /\ result' = "none"
    /\ offers' = [offers EXCEPT ![w] = 0]
    /\ UNCHANGED <<generation, accepted>>

\* 实际结果对外部系统可见，对通知库不可见。已经写出时，出口只可重报同一结果。
Write(r) ==
    /\ status = "sending" /\ slot # 0 /\ result = "none"
    /\ result' = r /\ accepted' = IF r = "accepted" THEN accepted + 1 ELSE accepted
    /\ UNCHANGED <<generation, status, charges, offers, slot>>
Crash(w) ==
    /\ offers' = [offers EXCEPT ![w] = 0]
    /\ slot' = IF slot = w THEN 0 ELSE slot
    /\ UNCHANGED <<generation, status, charges, accepted, result>>
Report ==
    /\ slot # 0 /\ result # "none"
    /\ status' = result /\ slot' = 0
    /\ UNCHANGED <<generation, charges, accepted, result, offers>>
Expire ==
    /\ status \in {"leased", "sending"}
    /\ status' = IF status = "leased" THEN "unarmed" ELSE "unknown"
    /\ slot' = 0
    /\ UNCHANGED <<generation, charges, accepted, result, offers>>
Reclaim ==
    /\ generation < 3 /\ Len(charges) < 2
    /\ (status \in {"unarmed", "rejected"} \/ (RetryUnknown /\ status = "unknown"))
    /\ generation' = generation + 1 /\ status' = "leased"
    /\ UNCHANGED <<charges, accepted, result, offers, slot>>

Next == (\E w \in Workers : Offer(w) \/ Arm(w) \/ Crash(w))
        \/ Write("accepted") \/ Write("rejected") \/ Report \/ Expire \/ Reclaim
Spec == Init /\ [][Next]_vars
OnePermitPerLease ==
    /\ \A i \in DOMAIN charges : charges[i][1] = charges[i][2]
    /\ Len(charges) = 2 => charges[1][2] < charges[2][2]
NoDoubleAcceptance == accepted <= 1
=============================================================================
