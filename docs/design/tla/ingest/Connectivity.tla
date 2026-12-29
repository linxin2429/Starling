----------------------------- MODULE Connectivity ----------------------------
(***************************************************************************)
(* p3-data §4.1。实现 services/data/internal/biz/analytics/state.go。       *)
(* 最大 (epoch, 状态秩) 的有效期届满后，低代和重复对不能重新证明状态。     *)
(* 已按时间归并同毫秒观测。把两代各三种状态按字典序编号，省略段长计算。   *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT KeepMaximum
VARIABLES best, known, observed, revived
vars == <<best, known, observed, revived>>
Init == best = 0 /\ known = FALSE /\ observed = {} /\ revived = FALSE
Observe(n) ==
    /\ observed' = observed \cup {n}
    /\ best' = IF n > best THEN n ELSE best
    /\ known' = (known \/ n > best)
    /\ revived' = (revived \/ (~known /\ known' /\ \E old \in observed : old >= n))
Expire ==
    /\ known /\ known' = FALSE /\ best' = IF KeepMaximum THEN best ELSE 0
    /\ UNCHANGED <<observed, revived>>
Spec == Init /\ [][Expire \/ \E n \in 1..6 : Observe(n)]_vars
NoOldEvidence == ~revived
=============================================================================
