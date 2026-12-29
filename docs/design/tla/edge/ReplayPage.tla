----------------------------- MODULE ReplayPage ----------------------------
\* p4-dataplane §10.3～10.6、§17，services/data/server/register_export.go
\* 的任务扩展和 processor 的 RenderUplink（计划）。一页一条 up_raw。
\* 写后崩溃也要在终态登记覆盖所有实际写入的采样区间，不能重复计数。
\* 用两个不相交的小时代替两个版本的采样区间；省略跨页及写入限额。
EXTENDS Naturals
CONSTANTS IncludePlanned, ScriptChange, GuardStep
VARIABLES script, planned, writes, prepared, terminal, count, repair
vars == <<script, planned, writes, prepared, terminal, count, repair>>

Init ==
    /\ script = 1 /\ planned = 0 /\ writes = {} /\ prepared = 0
    /\ terminal = FALSE /\ count = 0 /\ repair = {}

Plan ==
    /\ ~terminal /\ planned = 0
    /\ planned' = script
    /\ UNCHANGED <<script, writes, prepared, terminal, count, repair>>

Deploy ==
    /\ ScriptChange /\ script = 1 /\ script' = 2
    /\ UNCHANGED <<planned, writes, prepared, terminal, count, repair>>

\* 第二次渲染使用当前脚本，先写 TDengine，后提交任务进度。
Write ==
    /\ ~terminal /\ planned # 0 /\ prepared = 0
    /\ writes' = writes \cup {script} /\ prepared' = script
    /\ UNCHANGED <<script, planned, terminal, count, repair>>

Crash ==
    /\ prepared # 0 /\ prepared' = 0
    /\ UNCHANGED <<script, planned, writes, terminal, count, repair>>

Pending == IF IncludePlanned /\ planned # 0 THEN {planned} ELSE {}
Apply ==
    /\ prepared # 0 /\ (~GuardStep \/ ~terminal) /\ count < 2
    /\ terminal' = TRUE /\ count' = count + 1 /\ repair' = Pending \cup {prepared}
    /\ UNCHANGED <<script, planned, writes, prepared>>

\* 取消或超时失败。仅有已持久化的范围可供终态钩子使用。
Stop ==
    /\ ~terminal /\ prepared = 0
    /\ terminal' = TRUE /\ repair' = Pending
    /\ UNCHANGED <<script, planned, writes, prepared, count>>

Next == Plan \/ Deploy \/ Write \/ Crash \/ Apply \/ Stop
Spec == Init /\ [][Next]_vars
AllHoursRepaired == terminal => writes \subseteq repair
CountOnce == count <= 1
=============================================================================
