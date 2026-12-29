-------------------------- MODULE PurgeFence ----------------------------
\* 设计：p4-purge §6.1～6.4、§14.1。对应 services/data/internal/biz/ingest/plan.go
\* 的 Planner.prepare 与 data_tombstone 设计。只取有效产品下一台已删除设备、
\* 一个已启动 writer 和一条允许重放的旧属性。省略 schema 失效、键到期及产品级 DROP。
\* 有效墓碑命中后不能再写。核零后 16 天内重放不应重建子表。
CONSTANT UseFence
VARIABLES phase, cached, child, passed, closed
vars == <<phase, cached, child, passed, closed>>

Init ==
    /\ phase = "written" /\ cached = FALSE /\ child = TRUE
    /\ passed = FALSE /\ closed = FALSE

Refresh ==
    /\ ~cached /\ cached' = TRUE
    /\ UNCHANGED <<phase, child, passed, closed>>

WaitEffective ==
    /\ phase = "written" /\ phase' = "effective"
    /\ UNCHANGED <<cached, child, passed, closed>>

FirstPass ==
    /\ phase = "effective" /\ phase' = "verifying"
    /\ child' = FALSE /\ UNCHANGED <<cached, passed, closed>>

FinalPass ==
    /\ phase = "verifying" /\ phase' = "cleared"
    /\ child' = FALSE /\ UNCHANGED <<cached, passed, closed>>

Report ==
    /\ phase = "cleared" /\ phase' = "done"
    /\ UNCHANGED <<cached, child, passed, closed>>

\* 可随时收到重复消息。刷新失败不暂停，复查也不强制同步全部副本。
Replay ==
    /\ phase # "written"
    /\ (~UseFence \/ ~cached)
    /\ child' = TRUE
    /\ passed' = (passed \/ cached)
    /\ closed' = (closed \/ phase = "done")
    /\ UNCHANGED <<phase, cached>>

NextFor(timely) ==
    Refresh \/ WaitEffective \/ FirstPass \/ Report \/ Replay
    \/ (FinalPass /\ (~timely \/ cached))

Next == NextFor(FALSE)
Spec == Init /\ [][Next]_vars
\* 对照只取复查前已成功刷新过的调度，仍可在首遍之后重放。
TimelySpec == Init /\ [][NextFor(TRUE)]_vars
NoWriteOnHit == ~passed
NoRecreation == ~closed
=============================================================================
