------------------------------ MODULE NoticeLease -------------------------
\* p4-gateway §5.10、§6.3，p4-device-ops §5.3。
\* services/device/internal/biz 的 device_notice 派发器（计划）。
\* 老派发结果不能删掉合并后的意图，也不能结算新租约。
\* 只取一个影子行的两代，令牌 1、2 各领取一次，省略实际网络送达。
EXTENDS Naturals
CONSTANTS CheckGeneration, CheckToken
VARIABLES generation, token, held, deleted, lost, settledOther
vars == <<generation, token, held, deleted, lost, settledOther>>
Workers == {1, 2}

Init ==
    /\ generation = 1 /\ token = 0 /\ held = [w \in Workers |-> 0]
    /\ deleted = FALSE /\ lost = FALSE /\ settledOther = FALSE

Merge ==
    /\ ~deleted /\ generation = 1 /\ generation' = 2
    /\ UNCHANGED <<held, token, deleted, lost, settledOther>>

Claim(w) ==
    /\ ~deleted /\ token = 0 /\ held[w] = 0
    /\ token' = w /\ held' = [held EXCEPT ![w] = generation]
    /\ UNCHANGED <<generation, deleted, lost, settledOther>>

ExpireLease ==
    /\ token # 0 /\ token' = 0
    /\ UNCHANGED <<generation, held, deleted, lost, settledOther>>

Finish(w) ==
    /\ ~deleted /\ held[w] # 0 /\ token # 0
    /\ (~CheckToken \/ token = w)
    /\ deleted' = (~CheckGeneration \/ held[w] = generation)
    /\ lost' = (lost \/ (deleted' /\ held[w] # generation))
    /\ settledOther' = (settledOther \/ token # w)
    /\ token' = 0
    /\ UNCHANGED <<generation, held>>

Next == Merge \/ ExpireLease \/ (\E w \in Workers : Claim(w) \/ Finish(w))
Spec == Init /\ [][Next]_vars
PreserveMerged == ~lost
OwnerOnly == ~settledOther
=============================================================================
