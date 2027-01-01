----------------------------- MODULE DeadLetter -----------------------------
\* MQ-49、50、58，pkg/mq/consumer.go 的 spent、deadLetter。
\* 一个启用 DLQ 的 durable 持有一条消息，处理机会用尽后转入死信。
\* 服务端不限投递次数，由客户端按 NumDelivered 判断用尽。超过上限的投递不再调用 handler，只补做死信。
\* 省略消息头、DLQ 的去重窗口、暂停拉取与在途上限。重复写入死信视为同一条。
\* 不表示 AckWait 到期后旧执行者仍在运行的并发。它可能处理成功并确认，也可能再写一次死信，两者都是已有的结果。
EXTENDS Naturals
CONSTANTS
    MaxDeliver,  \* 客户端的处理次数上限
    ServerLimit, \* TRUE 为原方案：服务端达到上限后不再投递，只靠一次通告补转
    EarlyTerm,   \* TRUE 时写死信之前就终止原消息
    RunSpent,    \* TRUE 时超过上限的投递仍调用 handler
    Ageing,      \* TRUE 时原消息可以超过流的保留期
    Mixed        \* TRUE 时新旧副本并存，后启动的一方改写服务端上限
VARIABLES
    pc,      \* idle 由服务端持有，work 处理中，dlq 正在写死信，term 与 ack 等待服务端确认
    n,       \* NumDelivered，超过 MaxDeliver 后不再区分
    runs,    \* handler 被调用的次数
    saved,   \* 死信已经持久化
    acked,   \* 处理成功并已确认
    settled, \* 服务端不再持有该消息
    gone,    \* 原消息已被保留期删除
    advised, \* 服务端因达到上限放弃投递，唯一一次通告已经用掉
    limit    \* 服务端当前是否限制投递次数
vars == <<pc, n, runs, saved, acked, settled, gone, advised, limit>>

TypeOK ==
    /\ pc \in {"idle", "work", "dlq", "term", "ack"}
    /\ n \in 0..(MaxDeliver + 1)
    /\ runs \in 0..(MaxDeliver + 2)
    /\ {saved, acked, settled, gone, advised, limit} \subseteq BOOLEAN

Init ==
    /\ pc = "idle" /\ n = 0 /\ runs = 0
    /\ saved = FALSE /\ acked = FALSE /\ settled = FALSE /\ gone = FALSE /\ advised = FALSE
    /\ limit = ServerLimit

Held == ~settled /\ ~gone
\* 已经放弃的消息不会因为之后取消上限而恢复投递。
Deliverable == pc = "idle" /\ Held /\ ~advised /\ (limit => n < MaxDeliver)
Deliver ==
    /\ Deliverable
    /\ n' = IF n > MaxDeliver THEN n ELSE n + 1
    /\ IF n' > MaxDeliver /\ ~RunSpent
       THEN pc' = "dlq" /\ UNCHANGED runs
       ELSE pc' = "work" /\ runs' = IF runs > MaxDeliver + 1 THEN runs ELSE runs + 1
    /\ UNCHANGED <<saved, acked, settled, gone, advised, limit>>

\* 永久错误在任何一次投递都转死信，普通错误在用尽之前 Nak。
Finish ==
    /\ pc = "work"
    /\ \/ pc' = "ack"
       \/ pc' = "dlq"
       \/ n < MaxDeliver /\ pc' = "idle"
    /\ UNCHANGED <<n, runs, saved, acked, settled, gone, advised, limit>>

Store ==
    /\ pc = "dlq" /\ ~EarlyTerm
    /\ saved' = TRUE /\ pc' = "term"
    /\ UNCHANGED <<n, runs, acked, settled, gone, advised, limit>>
\* 未取得确认时死信可能已写入也可能没有，客户端只能 Nak。
StoreUnknown ==
    /\ pc = "dlq" /\ ~EarlyTerm
    /\ saved' \in {saved, TRUE} /\ pc' = "idle"
    /\ UNCHANGED <<n, runs, acked, settled, gone, advised, limit>>
TermFirst ==
    /\ EarlyTerm /\ pc = "dlq" /\ pc' = "term"
    /\ UNCHANGED <<n, runs, saved, acked, settled, gone, advised, limit>>

Confirm ==
    /\ pc \in {"term", "ack"}
    /\ pc' = "idle" /\ settled' = TRUE
    /\ acked' = (acked \/ pc = "ack")
    /\ UNCHANGED <<n, runs, saved, gone, advised, limit>>

\* 进程退出、处理超过 AckWait、确认丢失，服务端都按未确认处理。可发生在任意一步。
Abandon ==
    /\ pc # "idle" /\ pc' = "idle"
    /\ UNCHANGED <<n, runs, saved, acked, settled, gone, advised, limit>>

\* 原方案的补转。core 订阅可能收不到，取原件与写入也可能失败，没有第二次机会。
Advise ==
    /\ limit /\ pc = "idle" /\ Held /\ n >= MaxDeliver /\ ~advised
    /\ advised' = TRUE /\ saved' \in {saved, TRUE}
    /\ UNCHANGED <<pc, n, runs, acked, settled, gone, limit>>

Age ==
    /\ Ageing /\ Held /\ gone' = TRUE
    /\ UNCHANGED <<pc, n, runs, saved, acked, settled, advised, limit>>

\* 每个副本启动时按自己的版本更新服务端配置。
Switch ==
    /\ Mixed /\ limit' = ~limit
    /\ UNCHANGED <<pc, n, runs, saved, acked, settled, gone, advised>>

Next == Deliver \/ Finish \/ Store \/ StoreUnknown \/ TermFirst \/ Confirm \/ Abandon \/ Advise \/ Age \/ Switch
Spec == Init /\ [][Next]_vars
\* 死信流反复可用时，写入与确认各自总会成功一次。不限制失败和退出的次数。
Recovering == Spec /\ WF_vars(Deliver) /\ WF_vars(Finish) /\ SF_vars(Store) /\ SF_vars(Confirm)

\* 服务端放手之前，处理已成功或死信已持久化。
TermAfterStore == settled => (saved \/ acked)
\* 消息还没有着落时，服务端必须仍会投递它。
NeverStranded ==
    (pc = "idle" /\ Held /\ ~saved) => ENABLED (Deliver \/ Advise)
\* 反复使进程退出的消息最多调用 handler MaxDeliver 次。
BoundedRuns == runs <= MaxDeliver
\* 不考虑保留期时，死信流恢复后每条消息都有结果。
Resolved == <>settled
=============================================================================
