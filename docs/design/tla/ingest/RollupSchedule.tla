--------------------------- MODULE RollupSchedule ----------------------------
(***************************************************************************)
(* p3-data §7.1，ADR-0051。实现 services/data/internal/data/pg/ 的           *)
(* rollup_policy.go 和 rollup_schedule.go。                                *)
(* 末个产品停用，随即再次启用。计划注册回包只能激活对应修订的策略。       *)
(* 单租户单产品，省略配额计数、触发分钟与发生流水，允许依赖中断。         *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT CompareRevision
VARIABLES policy, schedule, rev, requests, settled
vars == <<policy, schedule, rev, requests, settled>>
Init ==
    /\ policy = "disabled" /\ schedule = "off"
    /\ rev = 0 /\ requests = {} /\ settled = 0
Enable ==
    /\ policy \in {"disabled", "suspended"} /\ rev < 2
    /\ policy' = "enabling" /\ schedule' = "registering" /\ rev' = rev + 1
    /\ requests' = requests \cup {rev'} /\ UNCHANGED settled
Stop ==
    /\ policy \in {"active", "enabling"}
    /\ policy' \in {"suspended", "disabled"} /\ schedule' = "disabling"
    /\ UNCHANGED <<rev, requests, settled>>
Disabled ==
    /\ schedule = "disabling" /\ schedule' = "off"
    /\ UNCHANGED <<policy, rev, requests, settled>>

\* requests 保存已发登记。响应可丢失、重复、延迟到下一次激活。
Reply(n) ==
    /\ schedule = "registering" /\ (CompareRevision => rev = n)
    /\ settled' = n /\ schedule' = "on"
    /\ UNCHANGED <<rev, policy, requests>>
Activate ==
    /\ policy = "enabling" /\ schedule = "on"
    /\ policy' = "active" /\ UNCHANGED <<rev, schedule, requests, settled>>
Next == Enable \/ Stop \/ Disabled \/ Activate \/ \E n \in requests : Reply(n)
Spec == Init /\ [][Next]_vars
CurrentSchedule == schedule = "on" => settled = rev
=============================================================================
