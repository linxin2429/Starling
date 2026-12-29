------------------------------ MODULE GrantReview ----------------------------
(***************************************************************************)
(* p3-integration §3.2，ADR-0052。实现 pkg/iamclient/grants.go、            *)
(* services/data/internal/biz/grant/grant.go 及 internal/data/client/grants.go。 *)
(* 已知撤销不能被旧回包或同权复启抵消。三个版本中任选一个发生改变。       *)
(* 限一个意图，省略权限集合计算、成员段和实际接收。广播可以永远不到。     *)
(***************************************************************************)
EXTENDS Naturals
CONSTANTS CheckEpoch, Invalidate, CheckDeadline
VARIABLES authority, known, state, response, lease, expired
vars == <<authority, known, state, response, lease, expired>>
Init ==
    /\ authority = "original" /\ known = 1 /\ state = "checking"
    /\ response = 0 /\ lease = 0 /\ expired = FALSE
Revoke ==
    /\ authority = "original" /\ authority' = "disabled"
    /\ UNCHANGED <<known, state, response, lease, expired>>
Restore ==
    /\ authority = "disabled" /\ authority' = "restored"
    /\ UNCHANGED <<known, state, response, lease, expired>>
Notify ==
    /\ authority # "original" /\ known' = 2
    /\ state' = IF state = "active" THEN "checking" ELSE state
    /\ lease' = 0 /\ UNCHANGED <<authority, response, expired>>
Read ==
    /\ state = "checking" /\ response = 0
    /\ response' = CASE authority = "original" -> 1
                      [] authority = "restored" -> 2
                      [] OTHER -> 3
    /\ expired' = FALSE /\ UNCHANGED <<authority, known, state, lease>>
Return ==
    /\ response # 0 /\ state = "checking"
    /\ state' = IF (Invalidate /\ response < known) \/ (CheckDeadline /\ expired) THEN "checking"
                ELSE IF response = 3 \/ (CheckEpoch /\ response # 1)
                     THEN "revoked" ELSE "active"
    /\ lease' = IF state' = "active" THEN response ELSE 0
    /\ response' = 0 /\ UNCHANGED <<authority, known, expired>>
\* 从发起复核算五秒。响应在本地待处理时也允许到期。
Deadline ==
    /\ response # 0 \/ state = "active"
    /\ expired' = TRUE /\ lease' = 0 /\ state' = "checking"
    /\ UNCHANGED <<authority, known, response>>
PauseOrRetry ==
    /\ state # "revoked" /\ state' \in {"checking", "paused"}
    /\ response' = 0 /\ lease' = 0 /\ UNCHANGED <<authority, known, expired>>
Next == Revoke \/ Restore \/ Notify \/ Read \/ Return \/ Deadline \/ PauseOrRetry
Spec == Init /\ [][Next]_vars
OriginalOnly == state = "active" => lease = 1
NoRevival == state = "active" => lease >= known
UnexpiredLease == state = "active" => ~expired
=============================================================================
