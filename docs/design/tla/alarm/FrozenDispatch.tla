------------------------- MODULE FrozenDispatch ----------------------------
\* notify §6.1、6.3、6.4、7.1、7.3，services/notify/internal/biz/{catalog,verification,deliver}.go。
\* 两笔同收件地址的业务通知，一次换址、一份合并材料。省略时区换算和审批人身份判定。
\* 挑战不得跨地址修订，已冻结的集合不可把失效成员删去后单独重发。
EXTENDS Naturals
CONSTANTS BindRevision, VerifyAll
Items == {1, 2}
VARIABLES catalog, address, challenge, verified, valid, window, bucket, frozen, attempts, invalid
vars == <<catalog, address, challenge, verified, valid, window, bucket, frozen, attempts, invalid>>

Init ==
    /\ catalog = "draft" /\ address = 1 /\ challenge = 0 /\ verified = 0
    /\ valid = Items /\ window = "quiet" /\ bucket = {} /\ frozen = {}
    /\ attempts = 0 /\ invalid = FALSE

Revise ==
    /\ \/ /\ catalog = "draft" /\ catalog' = "review"
       \/ /\ catalog = "review" /\ catalog' \in {"draft", "published"}
       \/ /\ catalog = "published" /\ catalog' = "disabled"
    /\ UNCHANGED <<address, challenge, verified, valid, window, bucket, frozen, attempts, invalid>>
ApproveContact ==
    /\ challenge # address /\ challenge' = address
    /\ UNCHANGED <<catalog, address, verified, valid, window, bucket, frozen, attempts, invalid>>
ChangeAddress ==
    /\ address = 1 /\ address' = 2 /\ verified' = 0
    /\ UNCHANGED <<catalog, challenge, valid, window, bucket, frozen, attempts, invalid>>
Verify ==
    /\ challenge # 0 /\ (~BindRevision \/ challenge = address)
    /\ verified' = challenge
    /\ UNCHANGED <<catalog, address, challenge, valid, window, bucket, frozen, attempts, invalid>>
Revoke ==
    /\ \E m \in valid : valid' = valid \ {m}
    /\ UNCHANGED <<catalog, address, challenge, verified, window, bucket, frozen, attempts, invalid>>

\* 始终引用原地址修订。失效成员只能在冻结前剔除，重试不再重新选择人群。
Ready == catalog = "published" /\ verified = 1 /\ address = 1
Wake ==
    /\ window = "quiet" /\ window' = "open"
    /\ UNCHANGED <<catalog, address, challenge, verified, valid, bucket, frozen, attempts, invalid>>
Join ==
    /\ Ready /\ window = "open"
    /\ \E m \in valid : bucket' = bucket \cup {m}
    /\ UNCHANGED <<catalog, address, challenge, verified, valid, window, frozen, attempts, invalid>>
Seal ==
    /\ window = "open" /\ bucket # {} /\ window' = "sealed"
    /\ UNCHANGED <<catalog, address, challenge, verified, valid, bucket, frozen, attempts, invalid>>
Freeze ==
    /\ window = "sealed"
    /\ frozen' = IF Ready THEN bucket \cap valid ELSE {}
    /\ window' = IF frozen' = {} THEN "canceled" ELSE "frozen"
    /\ UNCHANGED <<catalog, address, challenge, verified, valid, bucket, attempts, invalid>>
Arm ==
    /\ window = "frozen"
    /\ LET eligible == Ready /\ frozen \subseteq valid
           grant == IF VerifyAll THEN eligible ELSE Ready /\ frozen \cap valid # {}
       IN /\ window' = IF grant THEN "sending" ELSE "canceled"
          /\ attempts' = IF grant THEN attempts + 1 ELSE attempts
          /\ invalid' = (invalid \/ (grant /\ ~eligible))
    /\ UNCHANGED <<catalog, address, challenge, verified, valid, bucket, frozen>>
Reject ==
    /\ window = "sending" /\ attempts = 1 /\ window' = "frozen"
    /\ UNCHANGED <<catalog, address, challenge, verified, valid, bucket, frozen, attempts, invalid>>

Next == Revise \/ ApproveContact \/ ChangeAddress \/ Verify \/ Revoke
        \/ Wake \/ Join \/ Seal \/ Freeze \/ Arm \/ Reject
Spec == Init /\ [][Next]_vars
OriginalContact == verified = 0 \/ verified = address
WholeGroupEligible == ~invalid
=============================================================================
