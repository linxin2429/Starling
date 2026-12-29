----------------------------- MODULE ModuleClaim -----------------------------
\* ota.md §6.2、§6.5、§7.2。对应 services/ota/internal/biz/module 与 internal/data（设计阶段）。
\* 两个升级任务与一个回滚任务并发准备相同模块。保护未过期的占用，冲突先于版本比较。
\* 只观察一个未过期且无判定的时间窗口，省略尝试切换与地址签发。
EXTENDS Naturals, FiniteSets
CONSTANTS Serialize, ConflictFirst
VARIABLES owner, pending, granted, stopped, wrong
vars == <<owner, pending, granted, stopped, wrong>>
Jobs == {"A", "B", "rollback"}
Init ==
    /\ owner = "none" /\ pending = {} /\ granted = {}
    /\ stopped = {} /\ wrong = FALSE
Begin(j) ==
    /\ j \notin stopped
    /\ owner = "none" \/ Serialize
    /\ pending' = pending \cup {j}
    /\ UNCHANGED <<owner, granted, stopped, wrong>>
Commit(j) ==
    /\ j \in pending
    /\ pending' = pending \ {j}
    /\ UNCHANGED stopped
    /\ IF owner # "none" /\ owner # j /\ Serialize /\ ConflictFirst
       THEN UNCHANGED <<owner, granted, wrong>>
       ELSE IF j = "rollback"
       THEN /\ wrong' = (wrong \/ owner # "none")
            /\ UNCHANGED <<owner, granted>>
       ELSE IF owner = "none" \/ ~Serialize
       THEN /\ owner' = j /\ granted' = granted \cup {j} /\ UNCHANGED wrong
       ELSE UNCHANGED <<owner, granted, wrong>>
\* 结束事件和准备持有冲突的任务行锁，已开始的准备先提交。压缩最终释放为一次删除。
End(j) ==
    /\ j \notin pending /\ j \notin stopped
    /\ stopped' = stopped \cup {j}
    /\ owner' = IF owner = j THEN "none" ELSE owner
    /\ granted' = granted \ {j}
    /\ UNCHANGED <<pending, wrong>>
Next == \E j \in Jobs : Begin(j) \/ Commit(j) \/ End(j)
Spec == Init /\ [][Next]_vars
OneOwner == Cardinality(granted) <= 1
NoFalseRollback == ~wrong
=============================================================================
