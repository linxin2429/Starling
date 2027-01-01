------------------------------ MODULE ServiceOnce ------------------------------
\* ADR-0085，command §5.5–5.6、§6.1–6.2、§6.5，data-plane §5.5、§12.2。
\* services/command/internal/biz/{dispatch,outcome,command}.go，services/command/internal/data/downlink.go，
\* services/connector/internal/service/mqtt/engine/downlink.go。
\* 一条异步服务调用，两个可反复占用它的副本。只有确定未写出才再次下发，结果未知后等待回证，
\* 距首次可能写出满十分钟仍无回证则终结。只统计写入设备连接的次数，不依赖设备去重。
\* 省略队列容量、取消、有效期、retry 版本和脚本编码。没有会话时不发送也不写标记，归入停顿。
EXTENDS Naturals

CONSTANT Fault
Replicas == 1..2
VARIABLES pc, fresh, lease, live, marker, closed, doubt, outcome, copies
vars == <<pc, fresh, lease, live, marker, closed, doubt, outcome, copies>>

\* marker 为 unconfirmed_at，closed 为距它已满十分钟，lease 为 dispatch_until 所属的占用，live 为尚未到期。
Init ==
    /\ pc = [i \in Replicas |-> "idle"] /\ fresh = [i \in Replicas |-> FALSE]
    /\ lease = 0 /\ live = FALSE /\ marker = FALSE /\ closed = FALSE
    /\ doubt = FALSE /\ outcome = "open" /\ copies = 0

\* 混跑时第二个副本仍是旧版本，结果未知后在十分钟内继续补发。
Old(i) == Fault = "mixed" /\ i = 2

\* 占用与写标记在同一事务，先于任何下行请求。
Claim(i) ==
    /\ outcome = "open" /\ ~live /\ pc[i] = "idle"
    /\ ~marker \/ (~closed /\ (Old(i) \/ Fault = "claim"))
    /\ pc' = [pc EXCEPT ![i] = "first"] /\ fresh' = [fresh EXCEPT ![i] = ~marker]
    /\ marker' = TRUE /\ lease' = i /\ live' = TRUE
    /\ UNCHANGED <<closed, doubt, outcome, copies>>

\* 超时可能已写出，也可能没有，报文还可能在超时之后才到达接入节点。无响应者确定未写出，本轮可换节点再发一次。
Request(i, result, reached) ==
    /\ pc[i] \in {"first", "second", "again"} /\ ~closed /\ copies < 2
    /\ (result = "written" => reached) /\ (result = "miss" => ~reached)
    /\ \E next \in
           CASE result = "written" -> {"written"}
             [] pc[i] = "again" -> {"unknown"}
             [] result = "timeout" ->
                    {IF pc[i] = "first" /\ (Old(i) \/ Fault = "second") THEN "again" ELSE "unknown"}
             [] OTHER -> IF pc[i] = "first" THEN {"second", "miss"} ELSE {"miss"} :
           pc' = [pc EXCEPT ![i] = next]
    /\ copies' = IF reached THEN copies + 1 ELSE copies
    /\ UNCHANGED <<fresh, lease, live, marker, closed, doubt, outcome>>

\* WRITTEN 总要记录。其他结果只在仍持有本次占用时记录，确定未写出只清除自己写入的标记。
Record(i) ==
    /\ pc[i] \in {"written", "miss", "unknown"}
    /\ LET written == outcome = "open" /\ pc[i] = "written"
           held == outcome = "open" /\ lease = i
           clear == held /\ fresh[i] /\
                    ((pc[i] = "miss" /\ Fault # "clear") \/ (pc[i] = "unknown" /\ Fault = "forget"))
       IN  /\ outcome' = IF written THEN "sent" ELSE outcome
           /\ marker' = (marker /\ ~written /\ ~clear) /\ closed' = (closed /\ marker')
           /\ lease' = IF held \/ written THEN 0 ELSE lease
           /\ live' = (live /\ ~held /\ ~written)
           /\ doubt' = IF clear THEN FALSE ELSE (doubt \/ (held /\ pc[i] = "unknown"))
    /\ pc' = [pc EXCEPT ![i] = "idle"]
    /\ UNCHANGED <<fresh, copies>>

Crash(i) ==
    /\ pc[i] # "idle" /\ pc' = [pc EXCEPT ![i] = "idle"]
    /\ UNCHANGED <<fresh, lease, live, marker, closed, doubt, outcome, copies>>

\* 占用到期仍未记录结果，包含停顿和崩溃。停顿的副本之后还能继续执行。
LeaseExpires ==
    /\ live /\ live' = FALSE /\ doubt' = TRUE
    /\ UNCHANGED <<pc, fresh, lease, marker, closed, outcome, copies>>

\* 设备的送达回执或业务应答。
Evidence ==
    /\ outcome = "open" /\ copies > 0
    /\ outcome' = "confirmed" /\ marker' = FALSE /\ closed' = FALSE /\ live' = FALSE /\ lease' = 0
    /\ UNCHANGED <<pc, fresh, doubt, copies>>

Cutoff ==
    /\ marker /\ ~closed /\ closed' = TRUE
    /\ UNCHANGED <<pc, fresh, lease, live, marker, doubt, outcome, copies>>

\* 截止时的 retry 定时器或终结扫描置为 FAILED，原因是 COMMAND_DELIVERY_UNKNOWN。
Settle ==
    /\ outcome = "open" /\ marker /\ closed /\ ~live /\ Fault # "stuck"
    /\ outcome' = "unknown"
    /\ UNCHANGED <<pc, fresh, lease, live, marker, closed, doubt, copies>>

Next ==
    \/ \E i \in Replicas : Claim(i) \/ Record(i) \/ Crash(i)
    \/ \E i \in Replicas, result \in {"written", "miss", "timeout"}, reached \in BOOLEAN :
           Request(i, result, reached)
    \/ LeaseExpires \/ Evidence \/ Cutoff \/ Settle
\* 时间总会前进，终结扫描持续可用。副本恢复、设备应答都不作假设。
Spec == Init /\ [][Next]_vars /\ WF_vars(LeaseExpires) /\ WF_vars(Cutoff) /\ WF_vars(Settle)

TypeOK ==
    /\ pc \in [Replicas -> {"idle", "first", "second", "again", "written", "miss", "unknown"}]
    /\ fresh \in [Replicas -> BOOLEAN] /\ lease \in 0..2 /\ live \in BOOLEAN
    /\ marker \in BOOLEAN /\ closed \in BOOLEAN /\ doubt \in BOOLEAN
    /\ outcome \in {"open", "sent", "confirmed", "unknown"} /\ copies \in 0..2
WrittenOnce == copies <= 1
UncertainRetained == (outcome = "open" /\ copies > 0) => marker
OnlyUncertainFails == outcome = "unknown" => doubt
Settles == (outcome = "open" /\ marker) ~> (outcome # "open" \/ ~marker)
================================================================================
