------------------------------ MODULE CommandRetry ------------------------------
\* command §5.5–5.6、§6.2，data-plane §5.5、§12.2，ADR-0041。
\* services/command/internal/biz/{dispatch,outcome,events}.go。
\* 检查重投、租约换手、未知结果和设备去重窗口。固定一个在线设备和一个有 ID 的异步指令。
\* 从排队且 retry 版本 1 开始；省略队列容量、属性取代、脚本和设备重启。
EXTENDS Naturals

CONSTANT Fault
Jobs == 1..2
Phases == {"idle", "send", "second", "miss", "unknown", "written", "gone"}
VARIABLES pc, busy, version, marker, closed, queued, executions, stale
vars == <<pc, busy, version, marker, closed, queued, executions, stale>>

Init ==
    /\ pc = [i \in Jobs |-> "idle"] /\ busy = FALSE /\ version = 1
    /\ marker = 0 /\ closed = FALSE /\ queued = TRUE
    /\ executions = 0 /\ stale = FALSE

Current == IF pc[2] # "idle" THEN 2 ELSE 1

\* 版本只在成功记录需要重试的结果时推进，故两个占用者可能拿到同一版本。
Claim(i, v) ==
    /\ queued /\ ~busy /\ pc[i] = "idle" /\ (i = 1 \/ pc[1] # "idle")
    /\ v <= version /\ (v = version \/ Fault = "oldRetry")
    /\ LET stop == closed /\ Fault # "lateWrite"
       IN  /\ pc' = [pc EXCEPT ![i] = IF stop THEN "gone" ELSE "send"]
           /\ queued' = ~stop /\ busy' = ~stop
    /\ marker' = IF marker = 0 THEN i ELSE marker
    /\ stale' = (stale \/ v # version)
    /\ UNCHANGED <<closed, version, executions>>

\* 每次占用最多发两次，响应超时既可能已写出，也可能没写出。两个请求共用同一个报文 ID。
Request(i, result, reached) ==
    /\ pc[i] \in {"send", "second"}
    /\ (result = "written" => reached) /\ (result = "miss" => ~reached)
    /\ (~closed \/ ~reached \/ Fault = "lateWrite")
    /\ LET combined == CASE result = "written" -> "written"
                         [] pc[i] = "second" -> IF Fault = "forget" THEN result ELSE "unknown"
                         [] result = "unknown" -> "second"
                         [] OTHER -> result
       IN pc' = [pc EXCEPT ![i] = combined]
    /\ executions' = IF reached /\ (executions = 0 \/ closed) THEN executions + 1 ELSE executions
    /\ UNCHANGED <<busy, version, marker, closed, queued, stale>>

\* WRITTEN 即使迟到也能推进状态。其他结果须核对本轮占用，确定未写出只能清掉自己新建的标记。
Record(i) ==
    /\ pc[i] \in {"miss", "unknown", "written"}
    /\ LET written == pc[i] = "written"
           accepted == queued /\ (written \/ i = Current \/ Fault = "noLease")
           clear == accepted /\ (written \/ (pc[i] = "miss" /\ marker = i))
       IN  /\ pc' = [pc EXCEPT ![i] = "gone"]
           /\ busy' = (busy /\ ~accepted)
           /\ version' = IF accepted /\ ~written THEN version + 1 ELSE version
           /\ queued' = (queued /\ ~written)
           /\ marker' = IF clear THEN 0 ELSE marker
           /\ closed' = (closed /\ (written \/ ~clear))
           /\ stale' = (stale \/ (accepted /\ ~written /\ i # Current))
           /\ UNCHANGED executions

Crash(i) ==
    /\ pc[i] \notin {"idle", "gone"}
    /\ pc' = [pc EXCEPT ![i] = "gone"]
    /\ UNCHANGED <<busy, version, marker, closed, queued, executions, stale>>

LeaseExpires ==
    /\ busy /\ busy' = FALSE
    /\ UNCHANGED <<pc, version, marker, closed, queued, executions, stale>>

\* 到达 unconfirmed_at + 10 分钟前，未确认的写出均在设备去重窗口内。
Cutoff ==
    /\ ~closed /\ marker # 0 /\ closed' = TRUE /\ busy' = FALSE
    /\ UNCHANGED <<pc, version, marker, queued, executions, stale>>

Next ==
    \/ \E i \in Jobs, v \in 1..3 : Claim(i, v)
    \/ \E i \in Jobs, result \in {"miss", "written", "unknown"}, reached \in BOOLEAN :
           Request(i, result, reached)
    \/ \E i \in Jobs : Record(i) \/ Crash(i)
    \/ LeaseExpires \/ Cutoff
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ pc \in [Jobs -> Phases] /\ busy \in BOOLEAN /\ version \in 1..3
    /\ marker \in 0..2 /\ closed \in BOOLEAN /\ queued \in BOOLEAN
    /\ executions \in 0..4 /\ stale \in BOOLEAN
CurrentAttempt == ~stale
UncertainRetained == (queued /\ executions > 0) => marker # 0
OnceAtDevice == executions <= 1
==================================================================================
