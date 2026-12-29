--------------------------- MODULE RecoveryChain ----------------------------
(***************************************************************************)
(* p3-ingest-recovery §1～§2、§4，p3-ingest §7。                           *)
(* 实现 services/data/internal/data/pg/ingest_recovery_{epoch,tenants}.go。 *)
(* 封存后只许激活一代，所有租户的旧前缀归档和永久缺口都必须属于它。        *)
(* 新代名代表含静止切点的完整基线，略去密码学、时间线及模型路径重核。      *)
(***************************************************************************)
CONSTANT PinTarget
Tenants == {"A", "B"}
Targets == {"x", "y"}
VARIABLES phase, permit, bound, gaps
vars == <<phase, permit, bound, gaps>>
Init ==
    /\ phase = "offline" /\ permit = "none" /\ bound = "none"
    /\ gaps = [t \in Tenants |-> "none"]
Seal ==
    /\ phase = "offline" /\ phase' = "sealed"
    /\ UNCHANGED <<permit, bound, gaps>>

\* 审批表示双人核准、核对现场通过的一份有效订单。证据变化、到期或崩溃后必须重取。
Inspect ==
    /\ phase = "sealed" /\ permit' \in Targets \cup {"none"}
    /\ UNCHANGED <<phase, bound, gaps>>
Bind ==
    /\ phase = "sealed" /\ permit \in Targets
    /\ PinTarget => bound \in {"none", permit}
    /\ bound' = permit /\ UNCHANGED <<phase, permit, gaps>>
Archive(t) ==
    /\ phase = "sealed" /\ bound = permit /\ permit \in Targets
    /\ gaps[t] = "none" /\ gaps' = [gaps EXCEPT ![t] = bound]
    /\ UNCHANGED <<phase, permit, bound>>
Activate ==
    /\ phase = "sealed" /\ bound = permit /\ permit \in Targets
    /\ \A t \in Tenants : gaps[t] # "none"
    /\ phase' = "registered" /\ UNCHANGED <<permit, bound, gaps>>
Next == Seal \/ Inspect \/ Bind \/ Activate \/ \E t \in Tenants : Archive(t)
Spec == Init /\ [][Next]_vars
SingleBaseline == phase = "registered" => \A t \in Tenants : gaps[t] = bound
=============================================================================
