---------------------------- MODULE ReplayGuard ----------------------------
\* p3-ingest §3、4，processor/internal/data/plan_session.go。原序号 8、重放物理序号 5000。
\* 模拟一条普通上行先读边界，维护者整块回收，重放项随后读取。原文查找见 Restore。
EXTENDS Naturals
CONSTANT Independent
VARIABLES boundary, shared, result, observed
vars == <<boundary, shared, result, observed>>
Init ==
    /\ boundary = 4096 /\ shared = 0 /\ result = "wait" /\ observed = 0
First ==
    /\ shared = 0 /\ shared' = boundary
    /\ UNCHANGED <<boundary, result, observed>>
Advance ==
    /\ boundary = 4096 /\ boundary' = 8192
    /\ UNCHANGED <<shared, result, observed>>
Replay ==
    /\ shared # 0 /\ result = "wait"
    /\ observed' = boundary
    /\ result' = IF (IF Independent THEN boundary ELSE shared) >= 5000
                  THEN "finished" ELSE "invalid"
    /\ UNCHANGED <<boundary, shared>>
Spec == Init /\ [][First \/ Advance \/ Replay]_vars
OwnBoundary == (observed >= 5000) = (result = "finished")
=============================================================================
