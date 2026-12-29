------------------------------ MODULE Acceptance ------------------------------
\* P3 验收 §4、P4 验收 §2.4；test/internal/p3check 与 test/e2e。
\* 不能跨候选拼接通过证据，已确认的业务失败不能被采样异常冲掉。
\* 每次运行一项检查，旧候选与当前候选，各两项代表性门槛；不计算性能数据。
CONSTANTS MixBuilds, PreferInvalid
VARIABLES build, pc, item, faults, passed, report
vars == <<build, pc, item, faults, passed, report>>
Cases == {"load", "recovery"}
Faults == {"sampling", "assertion", "tool", "cleanup"}
Init ==
    /\ build = "old" /\ pc = "planned" /\ item = "load"
    /\ faults = {} /\ passed = {} /\ report = FALSE
Start(c) ==
    /\ pc = "planned" /\ ~report
    /\ pc' = "running" /\ item' = c
    /\ UNCHANGED <<build, faults, passed, report>>
Observe(f) ==
    /\ pc = "running" /\ f \notin faults
    /\ faults' = faults \cup {f}
    /\ UNCHANGED <<build, pc, item, passed, report>>
\* 只表达已证实失败、未证实且采样无效、工具中止与完成的区别。
Result ==
    CASE PreferInvalid /\ "sampling" \in faults -> "invalid"
      [] OTHER -> IF "assertion" \in faults \/ "cleanup" \in faults THEN "failed"
                  ELSE IF "tool" \in faults THEN "error"
                  ELSE IF "sampling" \in faults THEN "invalid" ELSE "pass"
Close ==
    /\ pc = "running" /\ pc' = Result
    /\ passed' = IF Result = "pass" THEN passed \cup {<<build,item>>} ELSE passed
    /\ UNCHANGED <<build, item, faults, report>>
NewRun ==
    /\ pc \notin {"running","planned"} /\ ~report
    /\ pc' = "planned" /\ faults' = {}
    /\ UNCHANGED <<build, item, passed, report>>
ChangeBuild ==
    /\ pc = "planned" /\ build = "old"
    /\ build' = "current"
    /\ UNCHANGED <<pc, item, faults, passed, report>>
Report ==
    /\ build = "current" /\ pc = "planned" /\ ~report
    /\ \A c \in Cases : <<build,c>> \in passed \/ (MixBuilds /\ <<"old",c>> \in passed)
    /\ report' = TRUE
    /\ UNCHANGED <<build, pc, item, faults, passed>>
Next == Close \/ NewRun \/ ChangeBuild \/ Report
        \/ (\E c \in Cases : Start(c)) \/ (\E f \in Faults : Observe(f))
Spec == Init /\ [][Next]_vars
SameCandidate == report => (\A c \in Cases : <<build,c>> \in passed)
FailureVisible == (pc \in {"invalid","error","pass"}) => "assertion" \notin faults
=============================================================================
