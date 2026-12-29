-------------------------- MODULE IncidentTimer ---------------------------
\* alarm §6.3、6.5、7.1、7.3，services/alarm/internal/biz/{instance,timer,timer_work}.go。
\* 两轮持续异常，各两级。省略排班和风暴桶，只观察形成处置候选的提交点。
\* 手工清除后不得在有效退出前开新单，升级仅对仍未接手的原实例同代生效一次，低级逐级合并。
EXTENDS Naturals
CONSTANTS RequireExit, Recheck, Highest
VARIABLES round, state, awaitExit, stage, timer, due, registered, proof, effects, merged, staleEffect
history == <<effects, merged, staleEffect>>
durable == <<round, state, awaitExit, stage, timer, due, registered, history>>
vars == <<durable, proof>>

Active == state \in {"firing", "ack", "handling"}
Intent == <<round, stage + 1>>
Live == state = "firing" /\ stage < 2 /\ timer \in {"pending", "armed"}
Init ==
    /\ round = 1 /\ state = "firing" /\ awaitExit = FALSE
    /\ stage = 0 /\ timer = "pending" /\ due = 0
    /\ registered = {} /\ proof = <<>> /\ effects = {} /\ merged = {} /\ staleEffect = FALSE

Operate ==
    /\ \/ /\ state = "firing" /\ state' = "ack" /\ timer' = "canceled"
       \/ /\ state = "ack" /\ state' = "handling" /\ UNCHANGED timer
       \/ /\ state = "cleared" /\ state' = "closed" /\ UNCHANGED timer
    /\ UNCHANGED <<round, awaitExit, stage, due, registered, proof, history>>

Clear(manual) ==
    /\ Active
    /\ state' = "cleared" /\ timer' = "canceled" /\ awaitExit' = manual
    /\ UNCHANGED <<round, stage, due, registered, proof, history>>

ExitSignal ==
    /\ awaitExit /\ awaitExit' = FALSE
    /\ UNCHANGED <<round, state, stage, timer, due, registered, proof, history>>

Raise ==
    /\ ~Active /\ round < 2 /\ (~RequireExit \/ ~awaitExit)
    /\ round' = round + 1 /\ state' = "firing" /\ stage' = 0 /\ timer' = "pending" /\ due' = 0
    /\ UNCHANGED <<awaitExit, registered, proof, history>>

\* 登记已生效但响应可丢失。回包只允许更新仍在等待的同一意图，旧回包是停顿。
Register ==
    /\ Live /\ registered' = registered \cup {Intent}
    /\ UNCHANGED <<round, state, awaitExit, stage, timer, due, proof, history>>
Arm ==
    /\ timer = "pending" /\ Intent \in registered /\ timer' = "armed"
    /\ UNCHANGED <<round, state, awaitExit, stage, due, registered, proof, history>>
Elapse ==
    /\ due < 2 /\ due' = due + 1
    /\ UNCHANGED <<round, state, awaitExit, stage, timer, registered, proof, history>>

\* 提示可重复，双丢后也可由 GetTimer 返回到期证据。一个进程保留锁外结果，另一个可先提交。
Verify ==
    /\ Live /\ Intent \in registered /\ stage < due
    /\ proof' = Intent /\ UNCHANGED durable
Crash == proof # <<>> /\ proof' = <<>> /\ UNCHANGED durable
Commit(p) ==
    /\ p # <<>>
    /\ (~Recheck \/ (Live /\ p = Intent))
    \* p 是唤醒所用的代次。形成候选时按提交时刻重算已到期的最高阶段。
    /\ LET candidate == IF Highest THEN <<round, due>> ELSE p IN
       /\ staleEffect' = (staleEffect \/ state # "firing" \/ p[1] # round
                          \/ p[2] # stage + 1 \/ candidate \in effects)
       /\ effects' = effects \cup {candidate}
       /\ merged' = merged \cup {<<round, n>> : n \in p[2]..(candidate[2] - 1)}
    /\ stage' = due
    /\ timer' = IF due = 2 THEN "fired" ELSE "pending"
    /\ UNCHANGED <<round, state, awaitExit, due, registered, proof>>
FastPath == Live /\ stage < due /\ timer = "armed" /\ Commit(Intent)

Next == Operate \/ Clear(TRUE) \/ Clear(FALSE) \/ ExitSignal \/ Raise
        \/ Register \/ Arm \/ Elapse \/ Verify \/ Crash \/ Commit(proof) \/ FastPath
Spec == Init /\ [][Next]_vars

LatchedUntilExit == awaitExit => ~Active
EscalateOnce == ~staleEffect
HighestDueOnly ==
    [][(stage' > stage) =>
       (/\ stage' = due
        /\ effects' = effects \cup {<<round, due>>}
        /\ merged' = merged \cup {<<round, n>> : n \in (stage + 1)..(due - 1)}
        /\ merged' \cap effects' = {})]_vars
=============================================================================
