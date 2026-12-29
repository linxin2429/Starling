--------------------------- MODULE ScriptBreaker --------------------------
\* script.md §6.1、6.3、7.1。services/script/internal/biz/{execute,breaker,admission}.go。
\* 重启后单副本单脚本，连续资源失败达到五次后禁止新批，半开只允许一个探测。
\* 另核实“最多再造成五次”的物理失败上界。忽略普通失败、滚动比例、回收与其他租户。
EXTENDS Naturals, FiniteSets

CONSTANT Fault
Slots == {1, 2}
\* 串行对照只改变可用槽位数。保留全部动作，包括故障、冷却和重试。
SingleSlot == {1}
VARIABLES phase, active, failures, probes, admittedWhileOpen, cooled
vars == <<phase, active, failures, probes, admittedWhileOpen, cooled>>

Init ==
    /\ phase = "closed"
    /\ active = {}
    /\ failures = 0
    /\ probes = {}
    /\ admittedWhileOpen = FALSE
    /\ cooled = FALSE

Start(i) ==
    /\ phase = "closed" \/ (Fault = "noGate" /\ phase = "open")
    /\ i \notin active
    /\ active' = active \cup {i}
    /\ admittedWhileOpen' = (admittedWhileOpen \/ phase = "open")
    /\ UNCHANGED <<phase, failures, probes, cooled>>

\* 第五次结果打开熔断，不会撤回已在执行的另一批。同一槽位一批只有一条。
Fail(i) ==
    /\ i \in active
    /\ active' = active \ {i}
    /\ failures' = IF failures < 6 THEN failures + 1 ELSE 6
    /\ phase' = IF phase = "closed" /\ failures' >= 5 THEN "open" ELSE phase
    /\ UNCHANGED <<probes, admittedWhileOpen, cooled>>

Cool ==
    /\ phase = "open"
    /\ phase' = "half"
    /\ cooled' = TRUE
    /\ UNCHANGED <<active, probes, failures, admittedWhileOpen>>

Probe(i) ==
    /\ phase = "half"
    /\ probes = {} \/ Fault = "noExclusion"
    /\ i \notin (active \cup probes)
    /\ probes' = probes \cup {i}
    /\ UNCHANGED <<phase, active, failures, admittedWhileOpen, cooled>>

Resolve(i, result) ==
    /\ i \in probes
    /\ probes' = probes \ {i}
    /\ phase' = CASE result = "ok" -> "closed"
                  [] result = "fault" -> "open"
                  [] OTHER -> "half"
    /\ failures' = IF result = "ok" THEN 0 ELSE failures
    /\ UNCHANGED <<active, admittedWhileOpen, cooled>>

Next ==
    \/ Cool
    \/ \E i \in Slots :
        \/ Start(i)
        \/ Fail(i)
        \/ Probe(i)
        \/ \E r \in {"ok", "fault", "excluded"} : Resolve(i, r)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ phase \in {"closed", "open", "half"}
    /\ active \subseteq Slots /\ probes \subseteq Slots /\ active \cap probes = {}
    /\ failures \in 0..6 /\ admittedWhileOpen \in BOOLEAN
    /\ cooled \in BOOLEAN

AdmissionStopped == ~admittedWhileOpen /\ (failures >= 5 => phase # "closed")
UniqueProbe == Cardinality(probes) <= 1
\* 在第一个冷却之前审查物理失败次数。正常流程的 admission 约束与此解读分开验证。
FivePhysicalFailures == ~cooled => failures <= 5
=============================================================================
