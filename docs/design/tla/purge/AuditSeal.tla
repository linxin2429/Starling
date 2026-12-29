---------------------------- MODULE AuditSeal ---------------------------
\* 设计：p4-iam §5.10、6，p4-operations §6.2、6.3；services/iam/internal/biz
\* 的 audit_ingest.go 是现有接收入口，log-seal.iam 是规划的封口任务。
\* 锁定对象与数据库登记必须一致，迟到提交不能改变已封窗口。
\* 两个小时，每小时至多一条日志。摘要以有序摘要序列代表，不模拟字节算法、
\* 多版本异常、人工登记差异或历史归档。崩溃保留桶和数据库，丢掉局部计算。
EXTENDS Naturals, Sequences
CONSTANTS WaitStable, CheckLock, CompareExisting
VARIABLES clock, pending, records, chain, bucket, lock, phase, digest
vars == <<clock, pending, records, chain, bucket, lock, phase, digest>>
Hours == 1..2
Hour == Len(chain) + 1

Init ==
    /\ clock = 0 /\ pending = Hours /\ records = {}
    /\ chain = <<>> /\ bucket = [h \in Hours |-> <<>>] /\ lock = {}
    /\ phase = "ready" /\ digest = <<>>

\* 0、2 为刚过整点，1、3 时已到延迟上界。仍在途的旧写入超时后另取时间。
Commit(h) ==
    /\ h \in pending /\ clock < 2 * h - 1
    /\ pending' = pending \ {h}
    /\ records' = records \cup {h}
    /\ UNCHANGED <<clock, chain, bucket, lock, phase, digest>>

Tick ==
    /\ clock < 3 /\ clock' = clock + 1
    /\ UNCHANGED <<pending, records, chain, bucket, lock, phase, digest>>

Compute ==
    /\ Hour \in Hours /\ phase = "ready"
    /\ clock >= IF WaitStable THEN 2 * Hour - 1 ELSE 2 * Hour - 2
    /\ digest' = Append(chain, Hour \in records)
    /\ phase' = "computed"
    /\ UNCHANGED <<clock, pending, records, chain, bucket, lock>>

Put ==
    /\ phase = "computed" /\ bucket[Hour] = <<>>
    /\ bucket' = [bucket EXCEPT ![Hour] = digest]
    /\ lock' \in {lock, lock \cup {Hour}}
    /\ phase' = "stored"
    /\ UNCHANGED <<clock, pending, records, chain, digest>>

AlreadyStored ==
    /\ phase = "computed" /\ bucket[Hour] # <<>>
    /\ CompareExisting => bucket[Hour] = digest
    /\ phase' = "stored"
    /\ UNCHANGED <<clock, pending, records, chain, bucket, lock, digest>>

Register ==
    /\ phase = "stored" /\ (Hour \in lock \/ ~CheckLock)
    /\ chain' = digest
    /\ phase' = "ready" /\ digest' = <<>>
    /\ UNCHANGED <<clock, pending, records, bucket, lock>>

LoseLeader ==
    /\ phase # "ready"
    /\ phase' = "ready" /\ digest' = <<>>
    /\ UNCHANGED <<clock, pending, records, chain, bucket, lock>>

\* 未登记前数据库恢复到缺少本小时行的时间点。锁定清单不回退。
Restore ==
    /\ Hour \in Hours /\ bucket[Hour] # <<>> /\ Hour \in records
    /\ records' = records \ {Hour}
    /\ phase' = "ready" /\ digest' = <<>>
    /\ UNCHANGED <<clock, pending, chain, bucket, lock>>

Next == (\E h \in Hours : Commit(h)) \/ Tick \/ Compute \/ Put
        \/ AlreadyStored \/ Register \/ LoseLeader \/ Restore
Spec == Init /\ [][Next]_vars

StableWindow == \A h \in 1..Len(chain) : chain[h] = (h \in records)
LockedManifest == \A h \in 1..Len(chain) : h \in lock
MatchingPrefix == \A h \in 1..Len(chain) : bucket[h] = SubSeq(chain, 1, h)
=============================================================================
