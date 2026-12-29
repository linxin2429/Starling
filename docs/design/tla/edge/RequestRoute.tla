---------------------------- MODULE RequestRoute ---------------------------
\* p4-contracts §3.2～3.3、§5，p4-dataplane §4.1、§13.1，
\* services/processor/internal/biz/publish.go 与 pkg/downlink 的请求扩展。
\* 一条分片请求，两个候选属主。转发应先获 PubAck，应答不能交给新连接。
\* 省略字节、下载内容、网关 ID 和通用身份，观察发布、换线、消费与应答。
CONSTANTS RequireAck, CheckConnection, Separate
VARIABLES kind, sent, ack, done, handled, session, delivered
vars == <<kind, sent, ack, done, handled, session, delivered>>
Owners == {"device", "ota"}

Init ==
    /\ kind \in Owners /\ sent = FALSE /\ ack = FALSE /\ done = FALSE
    /\ handled = {} /\ session = "original" /\ delivered = {}

Publish ==
    /\ ~done /\ sent' = TRUE
    /\ UNCHANGED <<kind, ack, done, handled, session, delivered>>
PubAck ==
    /\ sent /\ ack' = TRUE
    /\ UNCHANGED <<kind, sent, done, handled, session, delivered>>
Finish ==
    /\ (ack \/ (~RequireAck /\ sent)) /\ done' = TRUE
    /\ UNCHANGED <<kind, sent, ack, handled, session, delivered>>
Restart ==
    /\ ~done /\ ack' = FALSE
    /\ UNCHANGED <<kind, sent, done, handled, session, delivered>>
TakeOver ==
    /\ session' = "next"
    /\ UNCHANGED <<kind, sent, ack, done, handled, delivered>>
Consume(o) ==
    /\ sent /\ (~Separate \/ kind = o)
    /\ handled' = handled \cup {o}
    /\ UNCHANGED <<kind, sent, ack, done, session, delivered>>
Reply ==
    /\ handled # {} /\ (~CheckConnection \/ session = "original")
    /\ delivered' = delivered \cup {session}
    /\ UNCHANGED <<kind, sent, ack, done, handled, session>>
Next == Publish \/ PubAck \/ Finish \/ Restart \/ TakeOver \/ Reply
        \/ (\E o \in Owners : Consume(o))
Spec == Init /\ [][Next]_vars
ConfirmedBeforeFinish == done => ack
SingleOwner == handled \subseteq {kind}
OriginalConnection == "next" \notin delivered
=============================================================================
