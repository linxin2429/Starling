------------------------------- MODULE ReadCut -------------------------------
(***************************************************************************)
(* p3-ingest §5.2、p3-data §5.2。实现 services/data/internal/data/          *)
(* pg/coverage_read.go 和 tdengine/query_mirror.go。                        *)
(* 首轮两分区 U=(2,1)，网关第二分区的后到点不能借第一分区的界进入初算。   *)
(* 同采样时间一列，B 的接收时间更晚。省略跨库冲突、分页大小和授权校验。   *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT UseSource
Cut == <<2, 1>>
EventPartition == 1
SourcePartition == 2
VARIABLES mirror, reads
vars == <<mirror, reads>>
Init == mirror = {1} /\ reads = {}
Arrive ==
    /\ mirror' = mirror \cup {2}
    /\ UNCHANGED reads
Read ==
    LET p == IF UseSource THEN SourcePartition ELSE EventPartition
        visible == {s \in mirror : s <= Cut[p]}
    IN /\ reads' = reads \cup {IF 2 \in visible THEN 2 ELSE 1}
       /\ UNCHANGED mirror
Spec == Init /\ [][Read \/ Arrive]_vars
FixedFirstRead == reads \subseteq {1}
=============================================================================
