------------------------------ MODULE Renewal ------------------------------
\* p4-credentials §8.1～8.2、§10.2、§15，ADR-0059 约定 2～4。
\* services/pki/internal/biz（计划 CR-9），connector 首次使用回报（CR-10）。
\* 首次使用之前不因轮换退役；进入宽限后不得签发另一个后继。
\* 抽象为两次不同的申请，第二次在节流期之后；省略自然过期和会话缓存。
CONSTANTS RetireAtIssue, GuardGrace, RevokeSuccessor
VARIABLES parent, child, used, reported, reissued
vars == <<parent, child, used, reported, reissued>>

Init ==
    /\ parent = "active" /\ child = "none"
    /\ used = FALSE /\ reported = FALSE /\ reissued = FALSE

Issue ==
    /\ child = "none" /\ parent = "active"
    /\ child' = "valid"
    /\ parent' = IF RetireAtIssue THEN "grace" ELSE parent
    /\ UNCHANGED <<used, reported, reissued>>

Use ==
    /\ child = "valid" /\ used' = TRUE
    /\ UNCHANGED <<parent, child, reported, reissued>>

Report ==
    /\ used /\ ~reported /\ child = "valid"
    /\ reported' = TRUE
    /\ parent' = IF parent = "active" THEN "grace" ELSE parent
    /\ UNCHANGED <<child, used, reissued>>

Sweep ==
    /\ parent = "grace" /\ parent' = "retired"
    /\ UNCHANGED <<child, used, reported, reissued>>

Revoke ==
    /\ RevokeSuccessor /\ child = "valid" /\ reported
    /\ child' = "revoked"
    /\ UNCHANGED <<parent, used, reported, reissued>>

\* 逐字落实 §8.1 表第 8 条，“且后继仍有效”与宽限期判定为合取。
AnotherRequest ==
    /\ child \in {"valid", "revoked"} /\ parent # "retired"
    /\ ~(GuardGrace /\ parent = "grace" /\ child = "valid")
    /\ reissued' = (reissued \/ parent = "grace")
    /\ child' = "replaced"
    /\ UNCHANGED <<parent, used, reported>>

Next == Issue \/ Use \/ Report \/ Sweep \/ Revoke \/ AnotherRequest
Spec == Init /\ [][Next]_vars
FirstUseBeforeGrace == parent # "active" => used
GraceIsFinal == ~reissued
=============================================================================
