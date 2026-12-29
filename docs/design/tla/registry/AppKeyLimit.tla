------------------------------ MODULE AppKeyLimit ------------------------------
\* iam.md §7.4。services/iam/internal/biz/app_key.go 的 lockIssuableApp、planRotation。
\* 一项应用，原有一个标识，两个并发新增或轮换请求。省略密钥材料、缓存与清理周期。
\* 目标：仍在宽限内的旧项占用名额；轮换不能延长既定期限。
EXTENDS Integers, FiniteSets
CONSTANTS Serialize, Clip
New == {1, 2}
VARIABLES now, enabled, originalEnd, oldEnd, issued, live, checks
vars == <<now, enabled, originalEnd, oldEnd, issued, live, checks>>

\* 0、1、2 表示相对期限，3 表示长期有效。检查时计数不包含尚未落库的候选。
Init ==
    /\ now = 0 /\ enabled = TRUE
    /\ originalEnd \in {1, 3}
    /\ oldEnd = originalEnd
    /\ issued = {} /\ live = {}
    /\ checks = [i \in New |-> 0]

Valid == Cardinality(live) + (IF now < oldEnd THEN 1 ELSE 0)

Prepare(i) ==
    /\ i \notin issued /\ checks[i] = 0
    /\ checks' = [checks EXCEPT ![i] = Valid + 1]
    /\ UNCHANGED <<now, enabled, originalEnd, oldEnd, issued, live>>

\* -1 表示另行创建，0 表示轮换立即失效，1、2 表示两种宽限长度。
Commit(i, g) ==
    LET deadline == IF g = -1 \/ (Clip /\ oldEnd <= now + g)
                    THEN oldEnd ELSE now + g
        kept == IF now < oldEnd /\ deadline <= now THEN 0 ELSE 1
        base == IF Serialize THEN Valid ELSE checks[i] - 1
    IN
    /\ enabled /\ checks[i] # 0
    /\ g = -1 \/ now < oldEnd
    /\ base + kept <= 2
    /\ oldEnd' = deadline
    /\ issued' = issued \cup {i}
    /\ live' = live \cup {i}
    /\ checks' = [checks EXCEPT ![i] = 0]
    /\ UNCHANGED <<now, enabled, originalEnd>>

Delete ==
    /\ live' \in SUBSET live
    /\ oldEnd' \in {oldEnd, 0}
    /\ UNCHANGED <<now, enabled, originalEnd, issued, checks>>

Environment ==
    /\ now' \in now..2
    /\ enabled' \in BOOLEAN
    /\ checks' \in {checks, [i \in New |-> 0]}
    /\ UNCHANGED <<originalEnd, oldEnd, issued, live>>

Next ==
    \/ Delete \/ Environment
    \/ \E i \in New : Prepare(i) \/ \E g \in {-1, 0, 1, 2} : Commit(i, g)
Spec == Init /\ [][Next]_vars
AtMostTwo == Valid <= 2
OriginalDeadline == oldEnd <= originalEnd
=============================================================================
