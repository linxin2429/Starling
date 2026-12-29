---------------------------- MODULE SubEvidence ---------------------------
\* rule-sink.md §9.1～9.2、10.3。services/rule/internal/{data/subscription/index,biz/subscription/access}.go。
\* 同一消息的不同物理副本不能混用；同一票据最多建立一个会话，复核失效后不再读。
\* 一个订阅、两条同 ID 记录、两个并发握手。忽略具体协议帧、定位缓存与 WS 心跳。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
Clients == {1, 2}
Seqs == {1, 2}
VARIABLES ack, observed, enabled, revoked, valid, pending, opened, live, bad
vars == <<ack, observed, enabled, revoked, valid, pending, opened, live, bad>>

Init ==
    /\ ack = 0 /\ observed = {}
    /\ enabled = TRUE /\ revoked = FALSE /\ valid = TRUE
    /\ pending = {} /\ opened = {} /\ live = {} /\ bad = FALSE

\* 首次持久化的 PubAck 选定正式序号。observed 含索引接收和指定序号查证。
Record(seq) ==
    /\ ack = 0
    /\ ack' = seq
    /\ UNCHANGED <<observed, enabled, revoked, valid, pending, opened, live, bad>>

Index(seq) ==
    /\ observed' = observed \cup {seq}
    /\ UNCHANGED <<ack, enabled, revoked, valid, pending, opened, live, bad>>

ReadTicket(c) ==
    /\ valid /\ enabled /\ ~revoked /\ opened = {}
    /\ pending' = pending \cup {c}
    /\ UNCHANGED <<ack, observed, enabled, revoked, valid, opened, live, bad>>

Open(c) ==
    /\ c \in pending /\ enabled /\ ~revoked /\ valid
    /\ opened = {} \/ Fault = "noCAS"
    /\ pending' = pending \ {c}
    /\ opened' = opened \cup {c}
    /\ live' = live \cup {c}
    /\ UNCHANGED <<ack, observed, enabled, revoked, valid, bad>>

\* 票据到期不影响既有会话。失权关闭与收到广播可晚于授权变化。
Expire ==
    /\ valid' = FALSE
    /\ UNCHANGED <<ack, observed, enabled, revoked, pending, opened, live, bad>>

Disconnect(c) ==
    /\ live' = live \ {c}
    /\ UNCHANGED <<ack, observed, enabled, revoked, valid, pending, opened, bad>>

Toggle ==
    /\ enabled' = ~enabled /\ revoked' = TRUE
    /\ UNCHANGED <<ack, observed, valid, pending, opened, live, bad>>

\* 检查强复核时刻的资格，已开始写出的在途窗口不在这里裁决。
Read(c) ==
    /\ c \in live /\ enabled /\ ack # 0
    /\ ack \in observed \/ (Fault = "wrongSeq" /\ observed # {})
    /\ ~revoked \/ Fault = "reuseGrant"
    /\ bad' = (bad \/ revoked \/ ack \notin observed)
    /\ UNCHANGED <<ack, observed, enabled, revoked, valid, pending, opened, live>>

Next ==
    \/ Expire \/ Toggle
    \/ \E seq \in Seqs : Record(seq) \/ Index(seq)
    \/ \E c \in Clients : ReadTicket(c) \/ Open(c) \/ Disconnect(c) \/ Read(c)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ ack \in 0..2 /\ observed \subseteq Seqs
    /\ enabled \in BOOLEAN /\ revoked \in BOOLEAN /\ valid \in BOOLEAN
    /\ pending \subseteq Clients /\ opened \subseteq Clients /\ live \subseteq opened
    /\ bad \in BOOLEAN
SingleRedemption == Cardinality(opened) <= 1
ReadHasEvidence == ~bad
=============================================================================
