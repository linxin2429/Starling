------------------------ MODULE PlanRecovery ------------------------------
\* p4-dataplane §6.2～6.4，services/processor/internal/data/plan_codec.go。
\* 只建模已选定计划的读取门槛。两个读者分别支持至格式 1、2。第二个输出可能损坏。
\* 两个输出代表完整计划与损坏后缀的差别，省略字节布局、具体字段和依赖服务。
\* 竞选与发布顺序见 FrozenSubjects，凭证与回收由 ingest 模型检查。
EXTENDS Naturals
CONSTANTS CheckFormat, CheckAll, Independent
VARIABLES format, intact, ready, sent, done
vars == <<format, intact, ready, sent, done>>
Readers == {1, 2}

Init ==
    /\ format \in Readers /\ intact \in BOOLEAN
    /\ ready = {} /\ sent = {} /\ done = FALSE

Read(r) ==
    /\ ~done /\ r \notin ready
    /\ (~CheckFormat \/ r >= format) /\ (~CheckAll \/ intact)
    /\ ready' = ready \cup {r}
    /\ UNCHANGED <<format, intact, sent, done>>

Publish(r) ==
    /\ ~done /\ r \in ready
    /\ sent' = sent \cup {r}
    /\ UNCHANGED <<format, intact, ready, done>>

Finish(r) ==
    /\ ~done /\ r \in ready /\ r \in sent /\ intact
    /\ (Independent \/ ready = Readers)
    /\ done' = TRUE
    /\ UNCHANGED <<format, intact, ready, sent>>

Restart(r) ==
    /\ r \in ready
    /\ ready' = ready \ {r}
    /\ UNCHANGED <<format, intact, sent, done>>

Next == \E r \in Readers : Read(r) \/ Publish(r) \/ Finish(r) \/ Restart(r)
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Read(2)) /\ WF_vars(Publish(2)) /\ WF_vars(Finish(2))
Understood == \A r \in sent : r >= format
NoPartial == ~intact => sent = {} /\ ~done
\* 在新读者连续可用的执行中，无损计划最终完成。重启可无限发生。
Progress == (intact /\ <>[](2 \in ready)) => <>done
=============================================================================
