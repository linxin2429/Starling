-------------------------- MODULE PurgeFence ----------------------------
\* 设计：p4-purge §6.1～6.4、§14.1。对应 services/data/internal/biz/ingest/plan.go
\* 的 Planner.prepare 与 data_tombstone 设计。只取有效产品下一台已删除设备、
\* 一个可能落后的 writer 和一条允许重放的旧属性。其他副本均已追平。
\* 只取一代屏障，省略 schema 失效、键到期、产品级 DROP 和外部隔离证据的生成。
\* 有效墓碑命中后不能再写。核零后 16 天内重放不应重建子表。
\* 已追平并排空或已隔离后，清理持续成功执行时应能完成。
CONSTANT UseFence
VARIABLES phase, cached, child, passed, closed
VARIABLES owner, late, flight, pulse
core == <<phase, cached, child, passed, closed>>
writer == <<owner, late, flight>>
vars == <<core, writer, pulse>>

Start(initial) ==
    /\ phase = "written" /\ cached = FALSE /\ child = TRUE
    /\ passed = FALSE /\ closed = FALSE
    /\ owner = initial /\ late = FALSE /\ flight = "none" /\ pulse = FALSE

Init == Start("live")
MixedInit == Start("legacy")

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

\* 0297 基线。刷新失败不暂停，复查也不强制同步全部副本。
Replay ==
    /\ phase # "written"
    /\ (~UseFence \/ ~cached)
    /\ child' = TRUE
    /\ passed' = (passed \/ cached)
    /\ closed' = (closed \/ phase = "done")
    /\ UNCHANGED <<phase, cached>>

NextFor(timely) ==
    /\ Refresh \/ WaitEffective \/ FirstPass \/ Report \/ Replay
       \/ (FinalPass /\ (~timely \/ cached))
    /\ UNCHANGED <<writer, pulse>>

Next == NextFor(FALSE)
Spec == Init /\ [][Next]_vars
\* 对照只取复查前已成功刷新过的调度，仍可在首遍之后重放。
TimelySpec == Init /\ [][NextFor(TRUE)]_vars

\* 生效后再发布屏障代。旧读可晚于新读返回，不能倒退已经安装的快照。
Running == owner \in {"live", "acked"}
ReadOld ==
    /\ phase = "written" /\ Running /\ ~late
    /\ late' = TRUE /\ UNCHANGED <<core, owner, flight, pulse>>

Install ==
    /\ phase # "written" /\ Running /\ Refresh
    /\ UNCHANGED <<writer, pulse>>

OldReply(fault) ==
    /\ Running /\ late
    /\ cached' = (cached /\ fault # "rollback") /\ late' = FALSE
    /\ UNCHANGED <<phase, child, passed, closed, owner, flight, pulse>>

\* 批次在拿到写许可时已计入在途，直到后端有终局证据。
Admit ==
    /\ (Running \/ owner = "legacy") /\ (~UseFence \/ ~cached)
    /\ flight = "none" /\ flight' = "pending"
    /\ passed' = (passed \/ cached)
    /\ UNCHANGED <<phase, cached, child, closed, owner, late, pulse>>

Timeout ==
    /\ flight = "pending" /\ flight' = "unknown"
    /\ UNCHANGED <<core, owner, late, pulse>>

Resolve ==
    /\ flight # "none" /\ flight' = "none"
    /\ \E applied \in BOOLEAN :
        /\ child' = (child \/ applied)
        /\ closed' = (closed \/ (phase = "done" /\ applied))
    /\ UNCHANGED <<phase, cached, passed, owner, late, pulse>>

Acknowledge(fault) ==
    /\ owner = "live" /\ cached
    /\ flight = "none" \/ (fault = "timeout" /\ flight = "unknown")
    /\ owner' = "acked" /\ UNCHANGED <<core, flight, late, pulse>>

\* 进程终止后旧登记仍在，只有核实隔离和在途已结清才能退出登记。
Exit ==
    /\ Running \/ owner = "legacy"
    /\ owner' = "lost" /\ cached' = FALSE /\ late' = FALSE
    /\ UNCHANGED <<phase, child, passed, closed, flight, pulse>>

Retire ==
    /\ owner = "lost" /\ flight = "none"
    /\ owner' = "retired" /\ UNCHANGED <<core, flight, late, pulse>>

\* 后来者在开放写入前读取主库全量快照。
Join ==
    /\ owner = "retired" /\ owner' = "live" /\ cached' = (phase # "written")
    /\ UNCHANGED <<phase, child, passed, closed, late, flight, pulse>>

Ready == owner \in {"acked", "retired"}
Scan(fault) ==
    /\ pulse' = ~pulse /\ UNCHANGED writer
    /\ IF (Ready \/ fault = "skip") /\ phase \in {"effective", "verifying", "cleared"}
          /\ fault # "stall"
       THEN FirstPass \/ FinalPass \/ Report
       ELSE UNCHANGED core

Guarded(fault) ==
    \/ WaitEffective /\ owner # "legacy" /\ UNCHANGED <<writer, pulse>>
    \/ ReadOld \/ Install \/ OldReply(fault) \/ Admit \/ Timeout \/ Resolve
    \/ Acknowledge(fault) \/ Exit \/ Retire \/ Join \/ Scan(fault)

DrainedSpec == Init /\ [][Guarded("none")]_vars
RollingSpec == MixedInit /\ [][Guarded("none")]_vars
SkipSpec == Init /\ [][Guarded("skip")]_vars
TimeoutSpec == Init /\ [][Guarded("timeout")]_vars
RollbackSpec == Init /\ [][Guarded("rollback")]_vars
StallSpec == Init /\ [][Guarded("stall")]_vars
NoWriteOnHit == ~passed
NoRecreation == ~closed
CleanCompletion == phase = "done" => ~child
CompletionProgress ==
    ([]<>pulse /\ []<>(~pulse) /\ <>[](Ready /\ phase # "written")) => <>(phase = "done")
=============================================================================
