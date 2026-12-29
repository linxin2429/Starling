---------------------------- MODULE FailureRate ----------------------------
\* p4-contracts §6.3、p4-jobs §5.8、§6.4 的 job_progress、p4-acceptance §6。
\* 对应 api/proto/iot/command/v1/job.proto，biz/job 尚在设计阶段。
\* 分片和应等于逐设备重算；触发时快照正确，持续越线即使没有候选也最终暂停。
\* 两个副本各写一个分片，已放行的设备至多重试一次，恢复一次。略去速率与实时时限。
EXTENDS Integers, FiniteSets
CONSTANTS SmallStage, StaleDelta, SkipIdle, SkipDrain, CountRetry
VARIABLES round, state, row, tx, progress, trip, polling
business == <<round, state, row, tx, progress, trip>>
vars == <<business, polling>>
Devices == IF SmallStage THEN {1} ELSE {1, 2}
Shards == {1, 2}
Init ==
    /\ round = 1 /\ state = "running" /\ trip = "none" /\ polling = TRUE
    /\ row = [d \in Devices |-> [epoch |-> 0, failed |-> 0, attempts |-> 0]]
    /\ tx = [d \in Devices |-> 0]
    /\ progress = [s \in Shards |-> [epoch |-> 0, samples |-> 0, errors |-> 0]]

\* 两个目标均已放行。小阶段只取一个目标，结束后不重试。失败而未开始重试时不算收尾。
Retry(d) == ~SmallStage /\ row[d].attempts = 1 /\ row[d].failed = 1
Pending(d) == row[d].attempts = 0 \/ Retry(d)
Drained == SmallStage /\ (\A d \in Devices : ~Pending(d))
Samples == Cardinality({d \in Devices : row[d].epoch = round})
Errors == Cardinality({d \in Devices : row[d].epoch = round /\ row[d].failed = 1})
At(s, col) == IF progress[s].epoch = round THEN progress[s][col] ELSE 0
Total(col) == At(1, col) + At(2, col)
Expected == Samples > 0 /\ (Samples >= 2 \/ Drained) /\ 2 * Errors >= Samples
Trigger == /\ Total("samples") >= 1
           /\ (Total("samples") >= 2 \/ (Drained /\ ~SkipDrain))
           /\ Total("errors") * 100 >= 50 * Total("samples")

\* 尝试收尾读取当前轮次后，任务可能暂停、恢复，另一个执行可以先提交。
Begin(d) ==
    /\ tx[d] = 0 /\ Pending(d)
    /\ Retry(d) => (state = "running" /\ ~Trigger)
    /\ tx' = [tx EXCEPT ![d] = round]
    /\ UNCHANGED <<round, state, row, progress, trip>>
Commit(d,s,f) ==
    /\ tx[d] > 0
    /\ LET r == tx[d]
           old == row[d]
           p == progress[s]
           ds == IF old.epoch = r /\ ~CountRetry THEN 0 ELSE 1
           df == f - (IF old.epoch = r THEN old.failed ELSE 0)
           next == IF p.epoch > r /\ ~StaleDelta THEN p
                   ELSE IF p.epoch < r THEN [epoch |-> r, samples |-> ds, errors |-> df]
                   ELSE [p EXCEPT !.samples = @ + ds, !.errors = @ + df]
       IN /\ progress' = [progress EXCEPT ![s] = next]
          /\ row' = [row EXCEPT ![d] = [epoch |-> r, failed |-> f, attempts |-> old.attempts + 1]]
    /\ tx' = [tx EXCEPT ![d] = 0]
    /\ UNCHANGED <<round, state, trip>>
Poll ==
    /\ polling /\ state = "running" /\ Trigger
    /\ ~SkipIdle \/ (\E d \in Devices : Pending(d))
    /\ state' = "paused"
    /\ trip' = IF Expected /\ Samples = Total("samples") /\ Errors = Total("errors")
               THEN "matched" ELSE "wrong"
    /\ UNCHANGED <<round, row, progress, tx, polling>>
Pause ==
    /\ state = "running" /\ round = 1
    /\ state' = "manual"
    /\ UNCHANGED <<round, row, progress, tx, trip>>
Resume ==
    /\ state \in {"paused", "manual"} /\ round = 1
    /\ state' = "running" /\ round' = 2
    /\ UNCHANGED <<row, progress, tx, trip>>
Results == Pause \/ Resume \/ (\E d \in Devices : Begin(d))
           \/ (\E d \in Devices, s \in Shards, f \in {0,1} : Commit(d,s,f))
Next == Poll \/ (Results /\ UNCHANGED polling)
        \/ (polling' = ~polling /\ UNCHANGED business)
Spec == Init /\ [][Next]_vars /\ WF_vars(Poll)
CountsExact == Total("samples") = Samples /\ Total("errors") = Errors
SnapshotMatches == trip # "wrong"
TripWhenDue == (<>[]polling) => ((state = "running" /\ Expected) ~> (state # "running" \/ ~Expected))
=============================================================================
