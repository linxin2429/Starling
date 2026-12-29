---------------------------- MODULE SessionEpoch ----------------------------
\* connector §6.1、6.3、6.8–6.10、7.1、8.2，ADR-0020 约定 4。
\* services/connector/internal/biz/session/{lifecycle,control,reconcile}.go
\* 与 internal/data/registry/lua/{claim,release,reconcile}.lua。
\* 两节点各登记一次，按脚本执行顺序编号。不模拟时钟回退、计数器丢失、
\* 同名设备重建。保证待定踢线有效、旧下线不误删、成功对账后旧会话退出。
EXTENDS Naturals
CONSTANTS KeepKick, CompareOwner, CheckCounter
Nodes == 1..2
VARIABLES state, counter, entry, kicked, checked, droppedNew
vars == <<state, counter, entry, kicked, checked, droppedNew>>

Init ==
    /\ state = [i \in Nodes |-> "new"]
    /\ counter = 0 /\ entry = 0
    /\ kicked = FALSE /\ checked = FALSE /\ droppedNew = FALSE

\* 登记超时可在脚本前失败，也可在写入后丢应答。未知结果只核对，不重发。
Claim(i) ==
    /\ state[i] = "new" /\ i = counter + 1
    /\ state' = [state EXCEPT ![i] = "pending"]
    /\ entry' = i /\ counter' = i
    /\ UNCHANGED <<kicked, checked, droppedNew>>

Change(i, s) ==
    /\ state' = [state EXCEPT ![i] = s]
    /\ UNCHANGED <<entry, counter, kicked, checked, droppedNew>>

Reply(i) ==
    /\ state[i] = "pending"
    /\ Change(i, IF i = 1 /\ kicked /\ KeepKick THEN "closing" ELSE "active")

\* 踢线可以早于旧节点拿到脚本应答，也可以根本未投递。
Kick ==
    /\ counter = 2 /\ state[1] \in {"pending", "active"}
    /\ kicked' = TRUE
    /\ state' = IF state[1] = "pending" THEN state ELSE [state EXCEPT ![1] = "closing"]
    /\ UNCHANGED <<entry, counter, checked, droppedNew>>

\* 正常断开或登记后 CONNACK 未写出。发布失败时不删除，成功后才 release。
Confirm(i) ==
    /\ state[i] = "closing"
    /\ state' = [state EXCEPT ![i] = "done"]
    /\ LET clears == ~CompareOwner \/ entry = i
       IN /\ entry' = IF clears THEN 0 ELSE entry
          /\ droppedNew' = (droppedNew \/ (clears /\ i = 1 /\ entry = 2))
    /\ UNCHANGED <<counter, kicked, checked>>

Reconcile ==
    /\ state[1] = "active" /\ counter = 2
    /\ checked' = TRUE
    /\ IF entry = 2 \/ CheckCounter
          THEN /\ state' = [state EXCEPT ![1] = "closing"] /\ UNCHANGED entry
          ELSE /\ entry' = 1 /\ UNCHANGED state
    /\ UNCHANGED <<counter, kicked, droppedNew>>

Crash(i) ==
    /\ state[i] \in {"pending", "active", "closing", "unknown"}
    /\ Change(i, "lost")

\* 核对表与回收者均按登记条目决定是否补发离线。
Recover(i) ==
    /\ state[i] \in {"lost", "unknown"}
    /\ Change(i, IF entry = i THEN "closing" ELSE "done")

Step(i) ==
    \/ Claim(i) \/ Reply(i) \/ Confirm(i) \/ Crash(i) \/ Recover(i)
    \/ state[i] \in {"new", "pending"} /\ Change(i, "unknown")
    \/ state[i] \in {"pending", "active"} /\ Change(i, "closing")

Next == Kick \/ Reconcile \/ (\E i \in Nodes : Step(i))
Spec == Init /\ [][Next]_vars
PendingKickHonored == kicked => state[1] # "active"
NewEntrySurvives == ~droppedNew
ReconcileFencesOld == checked => state[1] # "active"
=============================================================================
