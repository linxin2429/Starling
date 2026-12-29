----------------------------- MODULE InboxCommit -----------------------------
\* P3 共享契约 §7.2、MQ-34、35，pkg/mq/inbox/inbox.go 的 MarkTx。
\* 同一业务键的本地副作用至多一次，确认时已提交。输入被接管后不再依赖本次处理进程。
\* 一个 durable，两个 mid 与两个副本。仅模拟 PG 本地效果，外部确认见各交付主题。
EXTENDS Naturals
CONSTANTS SplitAck, BypassInbox, IgnoreHistory
VARIABLES pc, inbox, effects, ack, expired
vars == <<pc, inbox, effects, ack, expired>>
Keys == {1, 2}
Workers == {1, 2}
Init ==
    /\ pc = [w \in Workers |-> <<"idle", 0>>]
    /\ inbox = {} /\ ack = {} /\ expired = {}
    /\ effects = [k \in Keys |-> 0]

\* 消息到达无序。AckWait 到期、回复丢失或重放可令两个副本同时持有同一 mid。
Receive(w, k) ==
    /\ pc[w][1] = "idle" /\ k \notin ack
    /\ pc' = [pc EXCEPT ![w] = <<"received", k>>]
    /\ UNCHANGED <<inbox, effects, ack, expired>>
Commit(w, k) ==
    /\ pc[w] = <<"received", k>>
    /\ effects[k] < 2
    /\ pc' = [pc EXCEPT ![w] = <<"committed", k>>]
    /\ IF (k \in inbox /\ ~BypassInbox) \/ (k \in expired /\ ~IgnoreHistory)
          THEN UNCHANGED <<inbox, effects>>
          ELSE /\ inbox' = inbox \cup {k}
               /\ effects' = [effects EXCEPT ![k] = @ + 1]
    /\ UNCHANGED <<ack, expired>>
Ack(w, k) ==
    /\ pc[w] = <<"committed", k>> \/ (SplitAck /\ pc[w] = <<"received", k>>)
    /\ ack' = ack \cup {k}
    /\ pc' = [pc EXCEPT ![w] = <<"idle", 0>>]
    /\ UNCHANGED <<inbox, effects, expired>>
\* 回滚或提交结果未知，丢掉本地状态；提交后的持久事实留存。
Lose(w) ==
    /\ pc[w][1] # "idle"
    /\ pc' = [pc EXCEPT ![w] = <<"idle", 0>>]
    /\ UNCHANGED <<inbox, effects, ack, expired>>
\* 清理后仍有独立业务记录，重放时用原业务键核实。expired 只表示该事实仍可查。
Purge(k) ==
    /\ k \in inbox
    /\ inbox' = inbox \ {k}
    /\ expired' = expired \cup {k}
    /\ UNCHANGED <<pc, effects, ack>>
Replay(k) ==
    /\ k \in ack
    /\ ack' = ack \ {k}
    /\ UNCHANGED <<pc, effects, inbox, expired>>
Next ==
    \/ \E w \in Workers : Lose(w)
    \/ \E k \in Keys : Purge(k) \/ Replay(k)
    \/ \E w \in Workers, k \in Keys : Receive(w,k) \/ Commit(w,k) \/ Ack(w,k)
Spec == Init /\ [][Next]_vars
EffectOnce == \A k \in Keys : effects[k] <= 1
AckAfterCommit == \A k \in ack : effects[k] > 0
=============================================================================
