---------------------------- MODULE UpgradeStage ----------------------------
\* p4-jobs.md §4.2、§5.3～5.6、§6.4 与 ota.md §6.2～6.3。
\* 对应 services/command/internal/biz/job 与 services/ota（均为设计阶段）。
\* 只看第一阶段，一台名额，两台候选，尚无人结束。检查账面名额与能取得固件的设备数。
\* 单个模块的占用在本段最短交错中尚未到期，省略重启后的版本判定。
EXTENDS Naturals, FiniteSets
CONSTANT CheckStage
VARIABLES state, held, delivered
vars == <<state, held, delivered>>
D == {1, 2}
Counted == {d \in D : state[d] # "ready"}
Init ==
    /\ state = [d \in D |-> "ready"]
    /\ held = {} /\ delivered = {}
Claim(d) ==
    /\ state[d] = "ready" /\ (~CheckStage \/ Counted = {})
    /\ state' = [state EXCEPT ![d] = "releasing"]
    /\ UNCHANGED <<held, delivered>>
Prepare(d) ==
    /\ state[d] = "releasing" /\ held' = held \cup {d}
    /\ UNCHANGED <<state, delivered>>
Send(d, written) ==
    /\ state[d] = "releasing" /\ d \in held
    /\ state' = [state EXCEPT ![d] = IF written THEN "progress" ELSE "ready"]
    /\ delivered' = IF written THEN delivered \cup {d} ELSE delivered
    /\ UNCHANGED held
\* firmware/get 读模块占用，无需 command 仍持有阶段名额。
Get(d) ==
    /\ d \in held
    /\ delivered' = delivered \cup {d}
    /\ UNCHANGED <<state, held>>
Notify == \E d \in D : Claim(d) \/ Prepare(d) \/ Send(d, TRUE) \/ Send(d, FALSE)
Next == Notify \/ (\E d \in D : Get(d))
Spec == Init /\ [][Next]_vars
\* 对照组只靠通知取得参数，仍允许首次未写出、归还名额和重新放行。
NotifyOnlySpec == Init /\ [][Notify]_vars
StageAccounting == Cardinality(Counted) <= 1
StageExposure == Cardinality(delivered) <= 1
=============================================================================
