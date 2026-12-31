--------------------------- MODULE QuotaConsumer ---------------------------
\* 配额设计 §14、§20。apps/iotctl/internal/natsinit/consumers.go 的预检、
\* 已激活来源代的原地更新和复核，services/rule/internal/service/workflow/consumer.go
\* 的新旧副本启动。省略其他消费者与 NATS 内部的消息投递和复制。
\* UpdateConsumer 没有配置版本前提。最后一次读和更新之间只允许新旧副本
\* 回写合法配置，未授权并发管理操作不在所保证的范围内。
CONSTANTS Rolling, Recheck, InPlace, Expand, Gate
VARIABLES pc, filters, retired, durable, unsafe, publishing
vars == <<pc, filters, retired, durable, unsafe, publishing>>

Known == {"P3", "P4"}
Abnormal == {"drift", "missing"}
Original == [id |-> 1, ack |-> 1, pending |-> {2}]
Rebuilt == [id |-> 2, ack |-> 0, pending |-> {}]
Running == {"preflight", "read", "write", "check"}

Init ==
    /\ pc = "preflight"
    /\ filters \in Known \cup Abnormal
    /\ retired = ~Rolling
    /\ durable = Original
    /\ unsafe = FALSE
    /\ publishing = FALSE

\* status 与 init 的只读检查采用相同的允许表，不自动修复其他配置。
Inspect ==
    /\ pc \in {"preflight", "check"}
    /\ pc' = IF filters \notin Known THEN "failed"
             ELSE IF pc = "preflight" THEN "read" ELSE "done"
    /\ UNCHANGED <<filters, retired, durable, unsafe, publishing>>

Read ==
    /\ pc = "read"
    /\ pc' = IF ~Expand THEN "check"
             ELSE IF filters = "P4" THEN "check"
             ELSE IF Recheck /\ filters \notin Known THEN "failed"
             ELSE "write"
    /\ UNCHANGED <<filters, retired, durable, unsafe, publishing>>

\* 服务端已经执行且响应丢失时，进程只能按失败处理。
Apply ==
    /\ pc = "write"
    /\ pc' \in {"check", "failed"}
    /\ unsafe' = (unsafe \/ filters \notin Known)
    /\ durable' = IF InPlace THEN durable ELSE Rebuilt
    /\ filters' = "P4"
    /\ UNCHANGED <<retired, publishing>>

\* 更新未生效就超时或调用进程在任意一步退出。
Stop ==
    /\ pc \in Running
    /\ pc' = "failed"
    /\ UNCHANGED <<filters, retired, durable, unsafe, publishing>>

Retry ==
    /\ pc \in {"done", "failed"}
    /\ pc' = "preflight"
    /\ UNCHANGED <<filters, retired, durable, unsafe, publishing>>

\* 预检通过后、再次读取之前，管理方可能改动配置或移除消费者。
Drift ==
    /\ pc = "read" /\ ~publishing
    /\ filters' \in Abnormal
    /\ UNCHANGED <<pc, retired, durable, unsafe, publishing>>

Boot ==
    /\ filters \in Known
    /\ filters' \in IF retired THEN {"P4"} ELSE Known
    /\ UNCHANGED <<pc, retired, durable, unsafe, publishing>>

Retire ==
    /\ ~retired /\ retired' = TRUE
    /\ UNCHANGED <<pc, filters, durable, unsafe, publishing>>

\* status 通过不能替代生产者放行时的检查。
Enable ==
    /\ pc = "done" /\ ~publishing
    /\ Gate => (retired /\ filters = "P4")
    /\ publishing' = TRUE
    /\ UNCHANGED <<pc, filters, retired, durable, unsafe>>

Advance == Inspect \/ Read \/ Apply
Next == Advance \/ Stop \/ Retry \/ Drift \/ Boot \/ Retire \/ Enable
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance)

TypeOK ==
    /\ pc \in Running \cup {"done", "failed"}
    /\ filters \in Known \cup Abnormal
    /\ durable \in {Original, Rebuilt}
    /\ {retired, unsafe, publishing} \subseteq BOOLEAN

PreserveProgress == durable = Original
OnlyKnown == ~unsafe
SafeToPublish == publishing => (retired /\ filters = "P4")
Upgraded == (pc = "preflight" /\ retired) ~>
            (pc = "failed" \/ (pc = "done" /\ filters = "P4"))
===========================================================================
