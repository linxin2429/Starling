---------------------------- MODULE RunEvidence ----------------------------
\* P4 验收 §2.4，阶段报告拟由 test/internal/p4check 取证。
\* 修复后重跑，报告仍可追到首次失败或无效证据。仅模拟一项检查、两轮。
\* 不模拟负载和证据内容，只检验运行号、关联和报告引用。
CONSTANTS KeepPrevious, FreshID
VARIABLES first, run, records, previous, published
vars == <<first, run, records, previous, published>>
Init ==
    /\ first \in {"failed", "invalid"}
    /\ run = 1 /\ records = [i \in {1,2} |-> "empty"]
    /\ previous = 0 /\ published = {}
Save ==
    /\ records[1] = "empty"
    /\ records' = [records EXCEPT ![1] = first]
    /\ UNCHANGED <<first, run, previous, published>>
Retry ==
    /\ records[1] = first /\ previous = 0
    /\ previous' = run /\ run' = IF FreshID THEN 2 ELSE 1
    /\ UNCHANGED <<first, records, published>>
Finish ==
    /\ previous # 0 /\ records[run] # "pass"
    /\ records' = [records EXCEPT ![run] = "pass"]
    /\ UNCHANGED <<first, run, previous, published>>
Publish ==
    /\ records[run] = "pass" /\ published = {}
    /\ published' = IF KeepPrevious THEN {previous, run} ELSE {run}
    /\ UNCHANGED <<first, run, previous, records>>
Next == Save \/ Retry \/ Finish \/ Publish
Spec == Init /\ [][Next]_vars
EvidenceRetained == published # {} =>
    (published = {1,2} /\ previous = 1 /\ run = 2 /\ records[1] = first /\ records[2] = "pass")
=============================================================================
