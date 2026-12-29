---------------------------- MODULE OrderedUplink ----------------------------
\* connector §6.7.1、§7.2，ADR-0020。services/connector/internal/biz/
\* uplink/{ordered,commit,partitions}.go。一条连接上已按序接收两条 QoS1，
\* 分区无流量时另有两个探测候选。不展开字节流、重试次数、其他分区。
\* 成功必须有 PubAck，不能越过前序报文，有结果后应派发回调或断开。
EXTENDS Naturals
CONSTANTS RequireAck, InOrder, DrainReady, ReserveProbe
Ids == 1..2
VARIABLES committed, observed, failed, sent, success, closed, stalled, backlog, probes
vars == <<committed, observed, failed, sent, success, closed, stalled, backlog, probes>>

Init ==
    /\ committed = {} /\ observed = {} /\ failed = {} /\ sent = {} /\ success = {}
    /\ closed = FALSE /\ stalled = FALSE /\ backlog = FALSE /\ probes = {}

Pending == Ids \ (observed \cup failed)

\* 写入和收到确认分开，单次超时可以发生在二者之间。同一 mid 重试不改变提交事实。
Store(i) ==
    /\ i \in Pending /\ ~closed
    /\ committed' = committed \cup {i}
    /\ UNCHANGED <<observed, failed, sent, success, closed, stalled, backlog, probes>>

PubAck(i) ==
    /\ i \in Pending /\ i \in committed /\ ~closed
    /\ observed' = observed \cup {i}
    /\ stalled' = FALSE
    /\ UNCHANGED <<committed, failed, sent, success, closed, backlog, probes>>

Deadline(i) ==
    /\ i \in Pending /\ ~closed
    /\ failed' = failed \cup {i}
    /\ UNCHANGED <<committed, observed, sent, success, closed, stalled, backlog, probes>>

Dispatch(i) ==
    /\ ~closed /\ i \notin sent
    /\ (i \notin Pending \/ ~RequireAck)
    /\ (~InOrder \/ i = 1 \/ 1 \in sent)
    /\ (DrainReady \/ i = 1)
    /\ sent' = sent \cup {i}
    /\ success' = IF i \in failed THEN success ELSE success \cup {i}
    /\ UNCHANGED <<committed, observed, failed, closed, stalled, backlog, probes>>

Close ==
    /\ ~closed /\ closed' = TRUE
    /\ UNCHANGED <<committed, observed, failed, sent, success, stalled, backlog, probes>>

\* 现有流量归零后，新连接并发申请探测。等待期间不可再发放同一分区的名额。
Reserve(i) ==
    /\ stalled /\ ~backlog /\ (closed \/ Pending = {})
    /\ (~ReserveProbe \/ probes = {})
    /\ probes' = probes \cup {i}
    /\ UNCHANGED <<committed, observed, failed, sent, success, closed, stalled, backlog>>

Partition ==
    /\ \/ stalled' = TRUE /\ UNCHANGED <<backlog, probes>>
       \/ backlog' = ~backlog /\ UNCHANGED <<stalled, probes>>
       \/ probes # {} /\ probes' = {} /\ stalled' \in BOOLEAN /\ UNCHANGED backlog
    /\ UNCHANGED <<committed, observed, failed, sent, success, closed>>

Next == Close \/ Partition \/ (\E i \in Ids : Store(i) \/ PubAck(i) \/ Deadline(i) \/ Dispatch(i) \/ Reserve(i))
Spec == Init /\ [][Next]_vars /\ (\A i \in Ids : WF_vars(Deadline(i)) /\ WF_vars(Dispatch(i)))

ConfirmedOnly == success \subseteq observed
Ordered == 2 \in sent => 1 \in sent
OneProbe == probes # Ids
Drained == <>(closed \/ sent = Ids)
=============================================================================
