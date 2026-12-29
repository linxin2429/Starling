----------------------------- MODULE ArchiveCheck ----------------------------
(***************************************************************************)
(* p3-data §5.5。实现 services/data/internal/biz/archive/check.go、         *)
(* services/data/internal/data/pg/archive_guard.go。                       *)
(* 恢复期间的空读，即使读后已恢复且表再度可查，也不能认定原记录缺失。     *)
(* 一个未超出 KEEP 的合法原键，初始有同摘要行。省略冲突、分页和重发预算。 *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT CompareRevision
VARIABLES revision, before, read, result
vars == <<revision, before, read, result>>
Init == revision = 1 /\ before = 0 /\ read = "none" /\ result = "pending"
Recover ==
    /\ revision < 3 /\ revision' = revision + 1
    /\ UNCHANGED <<before, read, result>>
Start ==
    /\ revision # 2 /\ before = 0 /\ result = "pending"
    /\ before' = revision /\ UNCHANGED <<revision, read, result>>
Query ==
    /\ before # 0 /\ read = "none"
    /\ read' = IF revision = 2 THEN "empty" ELSE "match"
    /\ UNCHANGED <<revision, before, result>>
Decide ==
    /\ read # "none" /\ result = "pending"
    /\ result' = IF revision = 2 \/ (CompareRevision /\ before # revision)
                 THEN "unknown" ELSE IF read = "empty" THEN "missing" ELSE "match"
    /\ UNCHANGED <<revision, before, read>>
Retry ==
    /\ result \in {"pending", "unknown"}
    /\ before' = 0 /\ read' = "none" /\ result' = "pending"
    /\ UNCHANGED revision
Spec == Init /\ [][Recover \/ Start \/ Query \/ Decide \/ Retry]_vars
NoFalseMissing == result # "missing"
=============================================================================
