------------------------- MODULE ArchiveProgress -------------------------
\* p4-dataplane.md §8.2～8.3，对应 services/data/internal/service/ingest_progress.go。
\* 一条不参与证明的归档、一个属性位置。序号集合代表 PG 位图，省略分片与确认压缩。
\* 归档先失败，再允许重投写入或在最后一次投递期间退出。事务超时未生效等价于原地等待。
EXTENDS Naturals
CONSTANT Fault
\* retained 表示主库已把原始数据下界推进到被丢弃点之后。新旧 API 与回退副本都能读取该证据。
VARIABLES archive, points, confirmed, paused, leaked, ready, retained
vars == <<archive, points, confirmed, paused, leaked, ready, retained>>
Init ==
    /\ archive = "pending" /\ points = "pending"
    /\ confirmed = {} /\ paused = FALSE /\ leaked = FALSE /\ ready = FALSE
    /\ retained = FALSE

\* 正常属性是第 2 号。若只有 ce-type 声称它是日志，不能越过未写入的属性。
Property ==
    /\ ~paused /\ points = "pending"
    /\ points' \in {"written", "outside"}
    /\ points' = "written" \/ retained \/ Fault = "legacy"
    /\ confirmed' = confirmed \cup {2}
    /\ UNCHANGED <<archive, paused, leaked, ready, retained>>
Retain ==
    /\ ~paused /\ points = "pending"
    /\ retained' = TRUE
    /\ UNCHANGED <<archive, points, confirmed, paused, leaked, ready>>
\* 旧点被丢弃，新点写成。镜像单独失败或缺少资格时，不推进属性位置，只登记镜像缺口。
\* 此时旧版 API 仍会读取原始列，因此下界必须先于镜像缺口持久化。
MirrorGap ==
    /\ ~paused /\ points = "pending"
    /\ retained \/ Fault = "mirror"
    /\ points' \in {"mirrorRetry", "unproven"}
    /\ UNCHANGED <<archive, confirmed, paused, leaked, ready, retained>>
\* 发送方把超过七天的点标为实时合格。不能将它当作普通过旧点确认。
Conflict ==
    /\ ~paused /\ points = "pending"
    /\ points' = "conflict"
    /\ confirmed' = IF Fault = "eligibility" THEN confirmed \cup {2} ELSE confirmed
    /\ UNCHANGED <<archive, paused, leaked, ready, retained>>
Mismatch ==
    /\ ~paused /\ points = "pending"
    /\ confirmed' = IF Fault = "header" THEN confirmed \cup {2} ELSE confirmed
    /\ UNCHANGED <<archive, points, paused, leaked, ready, retained>>

FirstFailure ==
    /\ ~paused /\ archive = "pending"
    /\ archive' = "retry"
    /\ confirmed' = IF Fault = "wait" THEN confirmed ELSE confirmed \cup {1}
    /\ UNCHANGED <<points, paused, leaked, ready, retained>>
FinalExit ==
    /\ archive = "retry" /\ ~ready
    /\ archive' = "lost"
    /\ UNCHANGED <<points, confirmed, paused, leaked, ready, retained>>
Write ==
    /\ ~paused /\ archive \in {"pending","retry"}
    /\ archive' = "written"
    /\ confirmed' = confirmed \cup {1}
    /\ UNCHANGED <<points, paused, leaked, ready, retained>>
Pause ==
    /\ ~ready
    /\ paused' = TRUE
    /\ UNCHANGED <<archive, points, confirmed, leaked, ready, retained>>
Held ==
    /\ paused
    /\ confirmed' = IF Fault = "held" THEN {1, 2} ELSE confirmed
    /\ leaked' = (leaked \/ confirmed' # confirmed)
    /\ UNCHANGED <<archive, points, paused, ready, retained>>
Resume ==
    /\ ready' = TRUE /\ paused' = FALSE
    /\ UNCHANGED <<archive, points, confirmed, leaked, retained>>

\* ready 只代表一次可持续的恢复。允许无限故障，未恢复时不要求活性。
Retry == Write /\ (archive # "retry" \/ Fault # "stuck")
Next == Property \/ Retain \/ MirrorGap \/ Conflict \/ Mismatch \/ FirstFailure \/ FinalExit \/ Retry \/ Pause \/ Held \/ Resume
Spec == Init /\ [][Next]_vars /\ WF_vars(Retry)
NoFalseProof == 2 \in confirmed => points \in {"written", "outside"}
LegacyReaderSafe == points \in {"outside", "mirrorRetry", "unproven"} => retained
UnrelatedDoesNotBlock == archive # "pending" => 1 \in confirmed
HeldNoProgress == ~leaked
RecoveredDelivery == (ready /\ archive = "retry") ~> (archive = "written")
==========================================================================
