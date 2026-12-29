------------------------- MODULE PurgeRecovery --------------------------
\* 设计：p4-purge §8.2、12.4，p4-operations §6.2，p4-acceptance §9.2。
\* 对应 api/proto/iot/common/v1/purge.proto，规划中的 purge reconcile、purge reopen。
\* 恢复到撤回前的冷静期要先人工核对；有证明、已开始及有新回执的对象不能漏做。
\* 仅选有可靠外部证据的一次恢复，不展开多份证明、逐行处理与旧游标。
CONSTANTS CheckHistory, IncludeRunning
VARIABLES history, state, reviewed, open, dirty, replay
vars == <<history, state, reviewed, open, dirty, replay>>

\* 前三种恢复 iam，后两种只恢复参与方。最后一种仍有同阶段的另一方未完成。
Init ==
    /\ history \in {"withdrawn", "unfinished", "proof", "done", "running"}
    /\ state = CASE history = "withdrawn" -> "cooling"
                  [] history = "unfinished" -> "disabled"
                  [] history = "proof" -> "active"
                  [] OTHER -> history
    /\ reviewed = FALSE /\ open = FALSE /\ dirty = TRUE /\ replay = FALSE

Reconcile ==
    /\ ~open
    /\ state' = CASE history = "withdrawn" -> "disabled"
                   [] history = "unfinished" -> "hold"
                   [] history = "proof" -> "purging"
                   [] OTHER -> state
    /\ replay' = (history \in {"proof", "done"} \/ (IncludeRunning /\ history = "running"))
    /\ reviewed' = TRUE
    /\ UNCHANGED <<history, open, dirty>>

Enable ==
    /\ ~open /\ (reviewed \/ ~CheckHistory)
    /\ open' = TRUE
    /\ UNCHANGED <<history, state, reviewed, replay, dirty>>

ApplyAgain ==
    /\ open /\ state = "hold"
    /\ state' = "cooling"
    /\ UNCHANGED <<history, reviewed, open, replay, dirty>>

Due ==
    /\ open /\ state = "cooling"
    /\ state' = "purging" /\ replay' = TRUE
    /\ UNCHANGED <<history, reviewed, open, dirty>>

Clear ==
    /\ open /\ replay /\ dirty
    /\ dirty' = FALSE
    /\ UNCHANGED <<history, state, reviewed, open, replay>>

\* 选中的参与方已经上报过，未重开时只需另一方完成，编排方即认为已完成。
PeerFinishes ==
    /\ open /\ state = "running" /\ (~replay \/ ~dirty)
    /\ state' = "done"
    /\ UNCHANGED <<history, reviewed, open, replay, dirty>>

Next == Reconcile \/ Enable \/ ApplyAgain \/ Due \/ Clear \/ PeerFinishes
Spec == Init /\ [][Next]_vars
RestoreBarrier ==
    /\ (history = "withdrawn" => ~replay)
    /\ (open /\ history = "proof" => (state = "purging" /\ replay))
    /\ (open /\ history = "done" => replay)
    /\ (open /\ history = "unfinished" => state \in {"hold", "cooling", "purging"})
ReopenReported == (history = "running" /\ state = "done") => ~dirty
=============================================================================
