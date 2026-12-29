-------------------------- MODULE PurgeStages ---------------------------
\* 设计：p4-purge §4.3、5.1～5.3、8.2～8.4、12.4。接口见
\* api/proto/iot/common/v1/purge.proto，pkg/purge 为设计中的实现位置。
\* 当前阶段须收齐当前轮次回执，反复成功轮询时最终推进。
\* 每个阶段至多两个代表服务，第二轮代表备份重开或租户重做；
\* 不展开批内计数、选择性复制旧回执、编排方库回退与证明内容。
EXTENDS Naturals
CONSTANTS MatchRound, Advance
VARIABLES scope, round, stage, job, reports, done, pulse
vars == <<scope, round, stage, job, reports, done, pulse>>

Last == CASE scope = "device" -> 1 [] scope = "product" -> 2 [] OTHER -> 3
Workers == 1..(Last + 1)
Phase(p) == IF p <= 2 THEN 1 ELSE p - 1
Current == {p \in Workers : Phase(p) = stage /\ (stage # 3 \/ round = 2)}
Ready == Current # {} /\ Current \subseteq done

Init ==
    /\ scope \in {"device", "product", "tenant"}
    /\ round = 1 /\ stage = 1 /\ done = {} /\ reports = {} /\ pulse = FALSE
    /\ job = [p \in Workers |-> "none"]

\* 任何一条投递或重发都重新 Resolve，未到阶段、已完成的直接确认。
Resolve(p) ==
    /\ p \in Current \ done /\ job[p] = "none"
    /\ job' = [job EXCEPT ![p] = "running"]
    /\ UNCHANGED <<scope, round, stage, reports, done, pulse>>

Execute(p) ==
    /\ job[p] \in {"running", "verifying", "blocked"}
    /\ job' = [job EXCEPT ![p] = "cleared"]
    /\ UNCHANGED <<scope, round, stage, reports, done, pulse>>

WaitOrRetry(p) ==
    /\ job[p] \in {"running", "verifying", "blocked"}
    /\ \E s \in {"running", "verifying", "blocked"} : job' = [job EXCEPT ![p] = s]
    /\ UNCHANGED <<scope, round, stage, reports, done, pulse>>

Send(p) ==
    /\ job[p] = "cleared"
    /\ reports' = reports \cup {<<round, p>>}
    /\ UNCHANGED <<scope, round, stage, job, done, pulse>>

\* 保留已发送的完成回执，可任意迟到或重复。响应丢失不修改本地状态。
Receive(r, p) ==
    /\ <<r, p>> \in reports /\ p \in Current
    /\ MatchRound => r = round
    /\ done' = done \cup {p}
    /\ UNCHANGED <<scope, round, stage, job, reports, pulse>>

Confirm(p) ==
    /\ p \in done /\ job[p] = "cleared"
    /\ job' = [job EXCEPT ![p] = "done"]
    /\ UNCHANGED <<scope, round, stage, reports, done, pulse>>

\* 成功取得行锁的这次轮询可与回执竞争。阶段、下一阶段 outbox 同事务。
Poll ==
    /\ pulse' = ~pulse
    /\ stage' = IF Ready /\ Advance THEN stage + 1 ELSE stage
    /\ UNCHANGED <<scope, round, job, reports, done>>

\* 租户第一轮完成前两阶段后立即重做；设备、产品在恢复参与方后整体重开。
Restart ==
    /\ round = 1
    /\ IF scope = "tenant" THEN stage = 3 ELSE stage > Last
    /\ round' = 2 /\ stage' = 1 /\ done' = {}
    /\ job' = [p \in Workers |-> "none"]
    /\ UNCHANGED <<scope, reports, pulse>>

Next == Poll \/ Restart
        \/ \E p \in Workers :
            Resolve(p) \/ Execute(p) \/ WaitOrRetry(p) \/ Send(p) \/ Confirm(p)
            \/ (\E r \in 1..2 : Receive(r, p))
Spec == Init /\ [][Next]_vars

FreshReceipts ==
    /\ \A p \in done : <<round, p>> \in reports
    /\ \A p \in Workers : Phase(p) < stage => p \in done

\* 无条件允许永久阻塞。若编排循环持续成功，收齐回执的阶段必离开。
Progress ==
    ([]<>pulse /\ []<>(~pulse)) =>
        \A r \in 1..2, s \in 1..3 :
            (Ready /\ round = r /\ stage = s) ~> (round # r \/ stage # s)
=============================================================================
