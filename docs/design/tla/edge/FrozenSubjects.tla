--------------------------- MODULE FrozenSubjects -------------------------
\* p4-dataplane §5、§6、§13.1，services/processor/internal/data/plan_output.go。
\* 两个副本竞争同一位置，两个身份都只能按赢家的身份与资格发布。
\* 省略真实字节、损坏检测和去重窗口，用二元组代表有序的两份输出。
EXTENDS Naturals
CONSTANTS UseWinner, WaitAll
VARIABLES version, draft, frozen, sent, pending, ack, done
vars == <<version, draft, frozen, sent, pending, ack, done>>
Workers == {1, 2}
Subjects == {1, 2}

Payload(v, s) == <<s, v, s = 1 \/ v = 1>>

Init ==
    /\ version = 1 /\ draft = [p \in Workers |-> 0]
    /\ frozen = 0 /\ sent = {} /\ done = FALSE
    /\ pending = [p \in Workers |-> {}] /\ ack = [p \in Workers |-> {}]

Change ==
    /\ version = 1 /\ version' = 2
    /\ UNCHANGED <<draft, frozen, sent, pending, ack, done>>

\* 首次读到空计划时准备候选。读取已有计划时使用持久化值。
Read(p) ==
    /\ ~done /\ draft[p] = 0
    /\ draft' = [draft EXCEPT ![p] = IF frozen = 0 THEN version ELSE frozen]
    /\ UNCHANGED <<version, frozen, sent, pending, ack, done>>

Select(p) ==
    /\ draft[p] # 0 /\ frozen = 0
    /\ frozen' = draft[p]
    /\ UNCHANGED <<version, draft, sent, pending, ack, done>>

Publish(p, s) ==
    /\ frozen # 0 /\ draft[p] # 0 /\ ~done
    /\ sent' = sent \cup {Payload(IF UseWinner THEN frozen ELSE draft[p], s)}
    /\ pending' = [pending EXCEPT ![p] = @ \cup {s}]
    /\ UNCHANGED <<version, draft, frozen, ack, done>>

PubAck(p, s) ==
    /\ s \in pending[p]
    /\ ack' = [ack EXCEPT ![p] = @ \cup {s}]
    /\ UNCHANGED <<version, draft, frozen, sent, pending, done>>

Finish(p) ==
    /\ IF WaitAll THEN ack[p] = Subjects ELSE ack[p] # {}
    /\ done' = TRUE
    /\ UNCHANGED <<version, draft, frozen, sent, pending, ack>>

\* 副本退出只清空本地数据，消息可已写入而没有收到 PubAck。
Restart(p) ==
    /\ ~done /\ draft' = [draft EXCEPT ![p] = 0]
    /\ pending' = [pending EXCEPT ![p] = {}] /\ ack' = [ack EXCEPT ![p] = {}]
    /\ UNCHANGED <<version, frozen, sent, done>>

Next == Change \/ (\E p \in Workers : Read(p) \/ Select(p) \/ Restart(p) \/ Finish(p)
                     \/ (\E s \in Subjects : Publish(p, s) \/ PubAck(p, s)))
Spec == Init /\ [][Next]_vars
OnlyWinningPlan == sent \subseteq {Payload(frozen, s) : s \in Subjects}
AllOutputsConfirmed == done => \E p \in Workers : ack[p] = Subjects
=============================================================================
