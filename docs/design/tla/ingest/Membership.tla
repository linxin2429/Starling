------------------------------ MODULE Membership -----------------------------
(***************************************************************************)
(* p3-integration §4.1～4.3，ADR-0052。实现 services/rule/internal/data/   *)
(* scope.go、access_scope.go。来源和目标都必须保持最初的成员段。           *)
(* 单一意图固定两个成员，省略授权复核、分批读取和外部实际写出。           *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT CompareSegment
Devices == {"source", "target"}
VARIABLES changes, through, snapshot, stale
vars == <<changes, through, snapshot, stale>>
Init ==
    /\ changes = [d \in Devices |-> 0] /\ through = changes
    /\ snapshot = [d \in Devices |-> 1] /\ stale = FALSE

\* 0 原段，1 移出，2 重入。每设备各一次移出、重入，可在一次追赶中一并取得。
Move(d) ==
    /\ changes[d] < 2 /\ changes' = [changes EXCEPT ![d] = @ + 1]
    /\ UNCHANGED <<through, snapshot, stale>>
CatchUp ==
    /\ through' = changes /\ UNCHANGED <<changes, snapshot, stale>>
Read ==
    /\ snapshot' = changes /\ UNCHANGED <<changes, through, stale>>
Permit ==
    /\ snapshot = through
    /\ \A d \in Devices : snapshot[d] # 1 /\ (CompareSegment => through[d] = 0)
    /\ stale' = (stale \/ \E d \in Devices : snapshot[d] = 2)
    /\ UNCHANGED <<changes, through, snapshot>>
Next == Read \/ CatchUp \/ Permit \/ \E d \in Devices : Move(d)
Spec == Init /\ [][Next]_vars
OriginalSegments == ~stale
=============================================================================
