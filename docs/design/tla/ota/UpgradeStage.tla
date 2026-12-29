---------------------------- MODULE UpgradeStage ----------------------------
\* p4-jobs.md §4.2、§5.3～5.6、§6.4 与 ota.md §6.2～6.3。
\* 对应 services/command/internal/biz/job 与 services/ota（均为设计阶段）。
\* 只看第一阶段，一台名额，两台候选。原场景尚无人结束，修订场景另含接管、重试和取消。
\* 保守地允许已登记的占用继续被查询，省略过期清除、重启后的版本判定和分片计数。
EXTENDS Naturals, FiniteSets
CONSTANT CheckStage
VARIABLES state, held, delivered, lease, pending, replies
network == <<lease, pending, replies>>
vars == <<state, held, delivered, network>>
D == {1, 2}
Counted == {d \in D : state[d] # "ready"}
Init ==
    /\ state = [d \in D |-> "ready"]
    /\ held = {} /\ delivered = {}
    /\ lease = [d \in D |-> 0] /\ pending = {} /\ replies = {}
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
Notify == /\ \E d \in D : Claim(d) \/ Prepare(d) \/ Send(d, TRUE) \/ Send(d, FALSE)
          /\ UNCHANGED network
Next == Notify \/ ((\E d \in D : Get(d)) /\ UNCHANGED network)
Spec == Init /\ [][Next]_vars
\* 对照组只靠通知取得参数，仍允许首次未写出、归还名额和重新放行。
NotifyOnlySpec == Init /\ [][Notify]_vars

\* 修订场景：1 为首次占用，2 为租约过期后接管同一尝试，3 为下一次尝试。
\* 请求、应答可以分别停留在途中，超时或副本退出不会撤销已经登记的模块占用。
Issue(d, n) ==
    /\ CASE n = 1 -> state[d] = "ready" /\ (~CheckStage \/ Counted = {})
         [] n = 2 -> state[d] = "releasing" /\ lease[d] = 1
         [] n = 3 -> state[d] = "retrying"
    /\ state' = [state EXCEPT ![d] = "releasing"]
    /\ lease' = [lease EXCEPT ![d] = n]
    /\ pending' = pending \cup {<<d,n>>}
    /\ UNCHANGED <<held, delivered, replies>>

Resolve(d, n, ready) ==
    /\ <<d,n>> \in pending
    /\ pending' = pending \ {<<d,n>>}
    /\ held' = IF ready THEN held \cup {d} ELSE held
    /\ replies' = replies \cup {<<d,n,ready>>}
    /\ UNCHANGED <<state, lease, delivered>>

\* READY 后通知确定未写出也不归还阶段名额。即使旧通知在换主后才到达，也计入收件人。
Finish(d, n, ready, written, fault) ==
    /\ <<d,n,ready>> \in replies /\ (written => ready)
    /\ replies' = replies \ {<<d,n,ready>>}
    /\ delivered' = IF written THEN delivered \cup {d} ELSE delivered
    /\ state' = [state EXCEPT ![d] =
          IF @ # "releasing" \/ (lease[d] # n /\ fault # "stale") THEN @
          ELSE IF ready THEN
              IF ~written /\ fault = "unwritten" THEN "ready" ELSE "progress"
          ELSE IF n = 1 \/ fault = "refund" THEN "ready" ELSE @]
    /\ UNCHANGED <<held, pending, lease>>

\* 超时后可以重试。取消或结算保留已放行记录，晚到的准备和通知仍可生效。
End(d, result) ==
    /\ state[d] \in {"releasing", "progress"}
    /\ result = "done" \/ (result = "retrying" /\ lease[d] < 3)
    /\ state' = [state EXCEPT ![d] = result]
    /\ UNCHANGED <<held, delivered, network>>
Admission(fault) ==
    \/ \E d \in D : (Get(d) /\ UNCHANGED network) \/ End(d,"done") \/ End(d,"retrying")
    \/ \E d \in D, n \in 1..3 :
        \/ Issue(d,n)
        \/ \E ready \in BOOLEAN :
            \/ Resolve(d,n,ready)
            \/ \E written \in BOOLEAN : Finish(d,n,ready,written,fault)
ChargedSpec == Init /\ [][Admission("none")]_vars
UnwrittenSpec == Init /\ [][Admission("unwritten")]_vars
RefundSpec == Init /\ [][Admission("refund")]_vars
StaleSpec == Init /\ [][Admission("stale")]_vars

StageAccounting == Cardinality(Counted) <= 1
StageExposure == Cardinality(delivered) <= 1
ModuleCharged == held \subseteq Counted
=============================================================================
