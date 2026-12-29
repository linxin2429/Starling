--------------------------- MODULE RevocationEpoch ---------------------------
\* apigw §5.6、§6.1、ADR-0031。services/apigw/internal/{biz/revocation,data/state_valkey}.go。
\* 同一条吊销的写入、落盘、确认分步进行。已确认的失效决定在切换或整表恢复时
\* 仍然有效。只观察窗口前的一个旧版本，省略真实时钟、身份解析和签名。
CONSTANTS WaitDurable, GuardRecovery
VARIABLES epoch, live, durable, acked, expired, pending
vars == <<epoch, live, durable, acked, expired, pending>>

Init ==
    /\ epoch = "normal" /\ live = FALSE /\ durable = FALSE
    /\ acked = FALSE /\ expired = FALSE /\ pending = "idle"

Apply ==
    /\ ~acked /\ pending = "idle"
    /\ live' = TRUE /\ pending' = "wrote"
    /\ UNCHANGED <<epoch, durable, acked, expired>>

Flush ==
    /\ pending = "wrote" /\ live
    /\ durable' = TRUE /\ pending' = "synced"
    /\ UNCHANGED <<epoch, live, acked, expired>>

Ack ==
    /\ (pending = "synced" \/ (~WaitDurable /\ pending = "wrote"))
    /\ acked' = TRUE /\ pending' = "idle"
    /\ UNCHANGED <<epoch, live, durable, expired>>

\* 进程退出或响应超时：尚未确认可再次投递，无论写入是否已生效。
Retry ==
    /\ pending' = "idle"
    /\ UNCHANGED <<epoch, live, durable, acked, expired>>

Failover ==
    /\ live' = durable
    /\ pending' = IF pending = "wrote" THEN "idle" ELSE pending
    /\ UNCHANGED <<epoch, durable, acked, expired>>

LoseTable ==
    /\ epoch' = "missing" /\ live' = FALSE /\ durable' = FALSE
    /\ pending' = IF pending = "wrote" THEN "idle" ELSE pending
    /\ UNCHANGED <<acked, expired>>

\* 首次读缺失、缺口回调或 DLQ 重置纪元。满窗口时旧版本已经过期。
Recover ==
    /\ epoch' = "recovering"
    /\ UNCHANGED <<live, durable, acked, pending, expired>>

Age ==
    /\ epoch = "recovering" /\ epoch' = "normal" /\ expired' = TRUE
    /\ UNCHANGED <<live, durable, acked, pending>>

Next == Apply \/ Flush \/ Ack \/ Retry \/ Failover \/ LoseTable \/ Recover \/ Age
Spec == Init /\ [][Next]_vars
RevocationHeld == acked => (expired \/ live \/ epoch = "missing" \/ (GuardRecovery /\ epoch = "recovering"))
=============================================================================
