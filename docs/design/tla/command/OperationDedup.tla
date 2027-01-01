---------------------------- MODULE OperationDedup ----------------------------
\* ADR-0085 的方案比较。command §5.5、device-sdk §6.4、协议 §4.9–4.10、data-plane §12.2。
\* services/command/internal/biz/dispatch.go，sdk/device-go/dedup/{store,file}.go。
\* 一次不可重复的操作，首次下发的结果未知，报文仍在途。之后平台可能以同一 id 补发，
\* 调用方也可能重新创建指令，得到另一个 id。统计设备实际执行的次数。
\* stop 的依据见 ServiceOnce。省略应答内容、同键异参、执行与落盘之间掉电（见 SDKDedup）和具体时长。
EXTENDS Naturals

CONSTANTS Guards, Faults, Reissue
VARIABLES cmd, net, resent, closed, rec, full, refused, executions
vars == <<cmd, net, resent, closed, rec, full, refused, executions>>
Ids == 1..2

\* stop：结果未知后平台不再补发。expire：设备按报文的截止时刻拒绝。durable：记录重启后仍在。
\* retain：记录保留到不会再有重复到达。reject：容量满时拒绝新操作，不淘汰记录。key：按业务标识判重，而非报文 id。
On(g) == g \in Guards /\ (g = "stop" \/ "legacy" \notin Faults)
Slot(id) == IF On("key") THEN 1 ELSE id

Init ==
    /\ cmd = 1 /\ net = {<<1, 1>>} /\ resent = FALSE /\ closed = FALSE
    /\ rec = [i \in Ids |-> FALSE] /\ full = FALSE /\ refused = FALSE /\ executions = 0

\* 平台只在首次可能写出后的十分钟内补发。
Resend ==
    /\ ~On("stop") /\ cmd = 1 /\ ~resent /\ ~closed
    /\ resent' = TRUE /\ net' = net \cup {<<1, 2>>}
    /\ UNCHANGED <<cmd, closed, rec, full, refused, executions>>

CallerReissues ==
    /\ Reissue /\ cmd = 1
    /\ cmd' = 2 /\ net' = net \cup {<<2, 1>>}
    /\ UNCHANGED <<resent, closed, rec, full, refused, executions>>

\* 满十分钟。没有 delay 时，截止前入队的报文都在截止前到达。
Close ==
    /\ ~closed /\ ("delay" \in Faults \/ net = {})
    /\ closed' = TRUE
    /\ UNCHANGED <<cmd, net, resent, rec, full, refused, executions>>

Receive(m) ==
    /\ m \in net /\ net' = net \ {m}
    /\ LET late == On("expire") /\ m[1] = 1 /\ closed /\ "clock" \notin Faults
           known == rec[Slot(m[1])]
           run == ~late /\ ~known /\ ~full
       IN  /\ refused' = (refused \/ (~late /\ ~known /\ full))
           /\ executions' = IF run THEN executions + 1 ELSE executions
           /\ rec' = IF run THEN [rec EXCEPT ![Slot(m[1])] = TRUE] ELSE rec
    /\ UNCHANGED <<cmd, resent, closed, full>>

RecordExpires(i) ==
    /\ closed /\ ~On("retain") /\ rec[i]
    /\ rec' = [rec EXCEPT ![i] = FALSE]
    /\ UNCHANGED <<cmd, net, resent, closed, full, refused, executions>>

\* 其他操作占满设备的去重容量。
Pressure ==
    /\ "evict" \in Faults
    /\ IF On("reject") THEN full' = TRUE /\ UNCHANGED rec
       ELSE rec' = [i \in Ids |-> FALSE] /\ UNCHANGED full
    /\ UNCHANGED <<cmd, net, resent, closed, refused, executions>>

\* 重启断开连接，在途报文丢失，之后只会收到新写出的报文。
Restart ==
    /\ "restart" \in Faults /\ net' = {}
    /\ rec' = IF On("durable") THEN rec ELSE [i \in Ids |-> FALSE]
    /\ UNCHANGED <<cmd, resent, closed, full, refused, executions>>

Next ==
    \/ Resend \/ CallerReissues \/ Close \/ Pressure \/ Restart
    \/ (\E m \in net : Receive(m)) \/ (\E i \in Ids : RecordExpires(i))
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ cmd \in Ids /\ net \subseteq {<<1, 1>>, <<1, 2>>, <<2, 1>>} /\ resent \in BOOLEAN
    /\ closed \in BOOLEAN /\ rec \in [Ids -> BOOLEAN] /\ full \in BOOLEAN /\ refused \in BOOLEAN
    /\ executions \in 0..3
AtMostOnce == executions <= 1
NeverRefused == ~refused
================================================================================
