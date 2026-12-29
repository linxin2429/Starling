----------------------------- MODULE ReplayPage ----------------------------
\* p4-dataplane §10.3～10.6、§17，services/data/server/register_export.go
\* 的任务扩展和 processor 的 RenderUplink（计划）。一页一条 up_raw。
\* 写后崩溃也要在终态登记覆盖所有实际写入的采样区间，不能重复计数。
\* 只有内容与计划一致的结果可写，含换版、同一小时内的值变化及重做。
\* 用结果编号代替摘要，不区分版本变化与非确定输出。省略跨页及写入限额。
EXTENDS Naturals
CONSTANTS IncludePlanned, ScriptChange, GuardStep
VARIABLES script, planned, candidate, writes, prepared, terminal, count, repair
vars == <<script, planned, candidate, writes, prepared, terminal, count, repair>>

\* 1 和 3 落在同一个小时，内容不同。2 会写入另一个小时。
Hour(result) == IF result = 3 THEN 1 ELSE result

Init ==
    /\ script = 1 /\ planned = 0 /\ candidate = 0 /\ writes = {} /\ prepared = 0
    /\ terminal = FALSE /\ count = 0 /\ repair = {}

Plan ==
    /\ ~terminal /\ planned = 0
    /\ planned' = script
    /\ UNCHANGED <<script, candidate, writes, prepared, terminal, count, repair>>

Deploy ==
    /\ ScriptChange /\ script = 1 /\ script' \in {2, 3}
    /\ UNCHANGED <<planned, candidate, writes, prepared, terminal, count, repair>>

\* 复核与写入间仍允许换版。写入只能使用已经复核的那份结果。
Render ==
    /\ ~terminal /\ planned # 0 /\ prepared = 0 /\ candidate = 0
    /\ candidate' = script
    /\ UNCHANGED <<script, planned, writes, prepared, terminal, count, repair>>

Write(check) ==
    /\ candidate # 0
    /\ CASE check = "content" -> candidate = planned
         [] check = "hour" -> Hour(candidate) = Hour(planned)
         [] check = "none" -> TRUE
    /\ writes' = writes \cup {candidate} /\ prepared' = candidate /\ candidate' = 0
    /\ UNCHANGED <<script, planned, terminal, count, repair>>

Crash ==
    /\ (prepared # 0 \/ candidate # 0) /\ prepared' = 0 /\ candidate' = 0
    /\ UNCHANGED <<script, planned, writes, terminal, count, repair>>

Pending == IF IncludePlanned /\ planned # 0 THEN {Hour(planned)} ELSE {}
Apply ==
    /\ prepared # 0 /\ (~GuardStep \/ ~terminal) /\ count < 2
    /\ terminal' = TRUE /\ count' = count + 1 /\ repair' = Pending \cup {Hour(prepared)}
    /\ UNCHANGED <<script, planned, candidate, writes, prepared>>

\* 取消、超时或渲染不一致时失败。终态钩子只能看到持久范围，在途写可晚于终态。
Stop ==
    /\ ~terminal
    /\ terminal' = TRUE /\ repair' = Pending
    /\ UNCHANGED <<script, planned, candidate, writes, prepared, count>>

Next(check) ==
    \/ Plan \/ Deploy \/ Render \/ Write(check) \/ Crash \/ Apply
    \/ Stop /\ (check # "none" \/ (candidate = 0 /\ prepared = 0))
Spec == Init /\ [][Next("content")]_vars
OriginalSpec == Init /\ [][Next("none")]_vars
HourOnlySpec == Init /\ [][Next("hour")]_vars
AllHoursRepaired == terminal => {Hour(w) : w \in writes} \subseteq repair
SameResult == writes \subseteq {planned}
CountOnce == count <= 1
=============================================================================
