----------------------------- MODULE OutboxRelay -----------------------------
\* MQ-38～42、ADR-0008，pkg/mq/outbox/{relay,store}.go 与 pkg/leader/leader.go。
\* 发布标记必须有持久收件，批次开始前须通过租约核验；另外检验发出瞬间的持有者。
\* 一行未发布记录，两任 leader。忽略批内其他行、退避时长和 operator 重新排队。
EXTENDS Naturals
CONSTANTS MarkEarly, SkipCheck
VARIABLES leader, pc, stored, published, staleStart, staleSend
vars == <<leader, pc, stored, published, staleStart, staleSend>>
Workers == {1, 2}
Init ==
    /\ leader = 1
    /\ pc = [i \in Workers |-> "idle"]
    /\ stored = FALSE /\ published = FALSE
    /\ staleStart = FALSE /\ staleSend = FALSE

\* 旧副本还没观测到失租。KV 校验、PG 加锁、交给 NATS 之间没有跨系统事务。
Takeover ==
    /\ leader = 1 /\ leader' = 2
    /\ UNCHANGED <<pc, stored, published, staleStart, staleSend>>
Check(i) ==
    /\ pc[i] = "idle" /\ i <= leader
    /\ SkipCheck \/ i = leader
    /\ pc' = [pc EXCEPT ![i] = "checked"]
    /\ staleStart' = (staleStart \/ i # leader)
    /\ UNCHANGED <<leader, stored, published, staleSend>>
Lock(i) ==
    /\ pc[i] = "checked" /\ ~published
    /\ \A j \in Workers : pc[j] \notin {"locked", "acked"}
    /\ pc' = [pc EXCEPT ![i] = "locked"]
    /\ UNCHANGED <<leader, stored, published, staleStart, staleSend>>

\* 超时对调用者只表现为未确认。已持久化但应答丢失时后续仍然可能重发。
Publish(i) ==
    /\ pc[i] = "locked"
    /\ \E result \in {"ok", "unknownStored", "unknownAbsent"} :
          /\ stored' = (stored \/ result # "unknownAbsent")
          /\ pc' = [pc EXCEPT ![i] = IF result = "ok" THEN "acked" ELSE "idle"]
    /\ staleSend' = (staleSend \/ i # leader)
    /\ UNCHANGED <<leader, published, staleStart>>
Commit(i) ==
    /\ pc[i] = "acked" \/ (MarkEarly /\ pc[i] = "locked")
    /\ published' = TRUE
    /\ pc' = [pc EXCEPT ![i] = "idle"]
    /\ UNCHANGED <<leader, stored, staleStart, staleSend>>
Crash(i) ==
    /\ pc[i] # "idle"
    /\ pc' = [pc EXCEPT ![i] = "idle"]
    /\ UNCHANGED <<leader, stored, published, staleStart, staleSend>>
Next == Takeover \/ (\E i \in Workers : Check(i) \/ Lock(i) \/ Publish(i) \/ Commit(i) \/ Crash(i))
Spec == Init /\ [][Next]_vars
\* 有序交接只在旧批已退出后换主，与任意时刻失租的现行配置作对照。
Coordinated == Init /\ [][Next /\ (leader # leader' => pc[1] = "idle")]_vars
MarkedAfterStore == published => stored
BatchStartsWithLease == ~staleStart
PublishWithLease == ~staleSend
=============================================================================
