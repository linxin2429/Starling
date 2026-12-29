----------------------------- MODULE ReplayFence -----------------------------
(***************************************************************************)
(* p3-ingest §2.2、§4.2。实现 services/data/internal/data 的                *)
(* dlq/replay_fence.go、pg/coverage_replay.go、pg/ingest_retire.go。        *)
(* 原 U 已满足关闭所需的旧检查点。并发重放不得在关闭后新增未证工作。        *)
(* 只取其后两个流位置，序号相对原流尾。省略租户、审计、内容校验。          *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT CompareTail
VARIABLES tail, prefix, request, protected, replayAt, closed
vars == <<tail, prefix, request, protected, replayAt, closed>>
Init ==
    /\ tail = 0 /\ prefix = 0 /\ request = "new"
    /\ protected = FALSE /\ replayAt = 0 /\ closed = FALSE

Reserve ==
    /\ ~closed /\ request = "new" /\ tail = 0
    /\ protected' = TRUE /\ request' = "wire"
    /\ UNCHANGED <<tail, prefix, replayAt, closed>>

\* 已在途的请求可晚于客户端超时或退出。未抵达、重复确认或竞争失败均不追加。
Resolve ==
    /\ request = "wire" /\ request' = "done"
    /\ \/ /\ tail < 2 /\ (CompareTail => tail = 0)
          /\ tail' = tail + 1 /\ replayAt' = tail'
          /\ UNCHANGED protected
       \/ /\ UNCHANGED <<tail, replayAt>>
          /\ protected' \in {FALSE, protected}
    /\ UNCHANGED <<closed, prefix>>

Other ==
    /\ tail < 2 /\ tail' = tail + 1
    /\ UNCHANGED <<prefix, request, protected, replayAt, closed>>

Prove ==
    /\ prefix < tail /\ prefix' = prefix + 1
    /\ UNCHANGED <<tail, request, protected, replayAt, closed>>

Close ==
    /\ ~closed /\ (~protected \/ prefix >= 1)
    /\ closed' = TRUE /\ protected' = FALSE
    /\ UNCHANGED <<tail, prefix, request, replayAt>>

Spec == Init /\ [][Reserve \/ Resolve \/ Other \/ Prove \/ Close]_vars
RetiredReplayProven == closed => replayAt <= prefix
=============================================================================
