------------------------------ MODULE CommandQueue ------------------------------
\* command §6.2、§6.7；services/command/internal/biz/rebuild.go。
\* 旧任务不可把失效槽标为 ready，完整丢失时上线不漏登记，代标记正常时还要修复局部丢失。
\* 一个槽、一条 PG 中持续排队的有效指令，两轮重建。省略分页、限速和队列淘汰。
EXTENDS Naturals

CONSTANT Fault
Rounds == 1..2
VARIABLES pc, generation, ready, member, trigger, available, stale, skipped
vars == <<pc, generation, ready, member, trigger, available, stale, skipped>>

Init ==
    /\ pc = [r \in Rounds |-> "idle"]
    /\ generation = 0 /\ ready = TRUE /\ member = TRUE /\ trigger = TRUE /\ available = TRUE
    /\ stale = FALSE /\ skipped = FALSE

Start(r) ==
    /\ ~ready /\ available /\ pc[r] = "idle"
    /\ pc' = [pc EXCEPT ![r] = "scan"]
    /\ generation' = r
    /\ UNCHANGED <<ready, member, trigger, available, stale, skipped>>

\* 核对 PG 行后补齐 Valkey 队列。设设备在线、已经满足补触发点的等待条件。
Scan(r) ==
    /\ available /\ pc[r] = "scan"
    /\ pc' = [pc EXCEPT ![r] = "repair"] /\ member' = TRUE
    /\ UNCHANGED <<generation, ready, trigger, available, stale, skipped>>

Repair(r) ==
    /\ available /\ pc[r] = "repair"
    /\ pc' = [pc EXCEPT ![r] = "checked"] /\ trigger' = TRUE
    /\ UNCHANGED <<generation, ready, member, available, stale, skipped>>

\* 持有者最后一次租约校验之后，槽可能再次丢失或被下一任接手。
Finish(r) ==
    /\ available /\ pc[r] = "checked"
    /\ pc' = [pc EXCEPT ![r] = "done"]
    /\ LET writes == generation = r \/ Fault = "blind"
       IN  /\ ready' = (ready \/ writes)
           /\ stale' = (stale \/ (writes /\ generation # r))
    /\ UNCHANGED <<generation, member, trigger, available, skipped>>

Crash(r) ==
    /\ pc[r] \notin {"idle", "done"}
    /\ pc' = [pc EXCEPT ![r] = "done"]
    /\ UNCHANGED <<generation, ready, member, trigger, available, stale, skipped>>

LoseSlot ==
    /\ generation' = 0 /\ ready' = FALSE /\ member' = FALSE
    /\ UNCHANGED <<pc, trigger, available, stale, skipped>>

\* 标记完好的槽也可能丢失队列键，或者定时器已进 DLQ 而不再触发。
PartialLoss ==
    /\ (\/ /\ member' = FALSE /\ UNCHANGED trigger
        \/ /\ trigger' = FALSE /\ UNCHANGED member)
    /\ UNCHANGED <<pc, generation, ready, available, stale, skipped>>

Online ==
    /\ LET schedules == member \/ (~ready /\ Fault # "trustEmpty")
       IN  /\ skipped' = (skipped \/ (~ready /\ ~schedules))
           /\ trigger' = (trigger \/ schedules)
    /\ UNCHANGED <<pc, generation, ready, member, available, stale>>

\* 正常槽的周期核对仍须先补队列再补触发点。持续可用才要求继续执行。
Periodic ==
    /\ ready /\ available /\ Fault # "noPeriodic" /\ ~(member /\ trigger)
    /\ member' = TRUE /\ trigger' = (member \/ trigger)
    /\ UNCHANGED <<pc, generation, ready, available, stale, skipped>>

ChangeAvailability ==
    /\ available' = ~available
    /\ UNCHANGED <<pc, generation, ready, member, trigger, stale, skipped>>

Next ==
    \/ \E r \in Rounds : Start(r) \/ Scan(r) \/ Repair(r) \/ Finish(r) \/ Crash(r)
    \/ LoseSlot \/ PartialLoss \/ Online \/ Periodic \/ ChangeAvailability
Spec == Init /\ [][Next]_vars /\ WF_vars(Periodic)

TypeOK ==
    /\ pc \in [Rounds -> {"idle", "scan", "repair", "checked", "done"}]
    /\ generation \in 0..2 /\ ready \in BOOLEAN /\ member \in BOOLEAN
    /\ trigger \in BOOLEAN /\ available \in BOOLEAN /\ stale \in BOOLEAN /\ skipped \in BOOLEAN
CurrentGeneration == ~stale
UnreadySchedules == ~skipped
RepairProgress == (<>[](ready /\ available)) => ([]<>member /\ (<>[]member => []<>trigger))
=================================================================================
