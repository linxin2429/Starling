----------------------------- MODULE PushRefresh -----------------------------
\* push §6.4–6.7、§7.1、ADR-0045，services/push/internal/biz/
\* {authentication,permission,revocation}.go。一条已认证连接，两个版本。
\* 用户授权版本下限在重投和换令牌期间均生效，暂停不会被其他核对误解除。
\* 不展开帧格式、配额和真实时间，仅含相同身份的认证请求。
EXTENDS Naturals
CONSTANTS TakeMax, RecheckAtAdopt, GuardPermission
VARIABLES uv, minimum, raised, phase, pending, staleAdopted
vars == <<uv, minimum, raised, phase, pending, staleAdopted>>

Init ==
    /\ uv = 1 /\ minimum = 1 /\ raised = FALSE
    /\ phase = "active" /\ pending = 0 /\ staleAdopted = FALSE

Broadcast(v) ==
    /\ phase # "closed"
    /\ minimum' = IF TakeMax /\ minimum > v THEN minimum ELSE v
    /\ raised' = (raised \/ v = 2)
    /\ phase' = IF uv < v /\ phase = "active" THEN "paused" ELSE phase
    /\ UNCHANGED <<uv, pending, staleAdopted>>

Verify(v) ==
    /\ phase # "closed" /\ pending = 0 /\ v >= minimum
    /\ pending' = v
    /\ UNCHANGED <<uv, minimum, raised, phase, staleAdopted>>

Adopt ==
    /\ phase # "closed" /\ pending # 0 /\ pending' = 0
    /\ IF ~RecheckAtAdopt \/ pending >= minimum
          THEN /\ uv' = pending
               /\ phase' \in {"active", "paused"}
               /\ staleAdopted' = (raised /\ pending = 1)
          ELSE UNCHANGED <<uv, phase, staleAdopted>>
    /\ UNCHANGED <<minimum, raised>>

Permission ==
    /\ phase = "paused"
    /\ phase' = IF GuardPermission /\ uv < minimum THEN "reauth" ELSE "active"
    /\ UNCHANGED <<uv, minimum, raised, pending, staleAdopted>>

Close ==
    /\ phase' = "closed" /\ pending' = 0
    /\ UNCHANGED <<uv, minimum, raised, staleAdopted>>

Next == Adopt \/ Permission \/ Close \/ (\E v \in 1..2 : Broadcast(v) \/ Verify(v))
Spec == Init /\ [][Next]_vars
VersionEnforced == (raised /\ phase = "active") => uv = 2
NoStaleSwap == ~staleAdopted
=============================================================================
