------------------------------ MODULE TimerScan ------------------------------
\* scheduler §6.3、ADR-0070。对照 services/scheduler/internal/{biz/dispatch,data/due}.go。
\* 同页中 A 持续到期，写者可锁住 A 重登同内容或低版本，也可在复核前替换 B。
\* covered 表示扫描水位已通过该页。省略多行锁顺序、换主和已投后的标记。
CONSTANT Fault
VARIABLES held, stage, covered, available, stale
vars == <<held, stage, covered, available, stale>>

Init == held = FALSE /\ stage = "idle" /\ covered = FALSE /\ available = TRUE /\ stale = FALSE
Acquire ==
    /\ ~held /\ (stage # "queued" \/ Fault = "barge")
    /\ held' = TRUE /\ UNCHANGED <<stage, covered, available, stale>>
Release ==
    /\ held /\ held' = FALSE /\ UNCHANGED <<stage, covered, available, stale>>
Queue ==
    /\ stage = "idle" /\ stage' = "queued" /\ stale' = FALSE
    /\ UNCHANGED <<held, covered, available>>
ReplaceB ==
    /\ stage = "queued" /\ ~stale /\ stale' = TRUE
    /\ UNCHANGED <<held, stage, covered, available>>
Read ==
    /\ stage = "queued" /\ ~held /\ available
    /\ stage' = IF stale /\ Fault = "discard" THEN "idle" ELSE "read"
    /\ UNCHANGED <<held, covered, available, stale>>
Skip ==
    /\ stage = "queued" /\ held /\ Fault = "skip"
    /\ stage' = "idle" /\ UNCHANGED <<held, covered, available, stale>>
Publish ==
    /\ stage = "read" /\ available /\ stage' = "sent" /\ covered' = ~stale
    /\ UNCHANGED <<held, available, stale>>
\* 依赖中断或预算不足，读页失败或确认未知，下一轮从头重查。
Fail ==
    /\ stage \in {"queued", "read"} /\ ~available
    /\ stage' = "idle" /\ covered' = (covered \/ Fault = "advance")
    /\ UNCHANGED <<held, available, stale>>
Toggle ==
    /\ available' = ~available /\ UNCHANGED <<held, stage, covered, stale>>
Next == Acquire \/ Release \/ Queue \/ ReplaceB \/ Read \/ Skip \/ Publish \/ Fail \/ Toggle
Spec == Init /\ [][Next]_vars /\ WF_vars(Queue) /\ WF_vars(Read) /\ WF_vars(Publish)

TypeOK ==
    /\ held \in BOOLEAN /\ stage \in {"idle", "queued", "read", "sent"}
    /\ covered \in BOOLEAN /\ available \in BOOLEAN /\ stale \in BOOLEAN
SafeWatermark == covered => stage = "sent" /\ ~stale
ScanProgress == ((<>[]available) /\ ([]<>~held)) => <>(stage = "sent")
=============================================================================
