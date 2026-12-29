--------------------------- MODULE PublishHandover ---------------------------
\* ADR-0077，MQ-39，pkg/mq/outbox/relay.go 的候选交接协议。两任执行者，一项旧批许可。
\* KV 可在任意一步换主。执行权另按持久许可交接，旧批发出和落流时不得已转交。
\* 超时不撤回网络中的包，退出只丢内存。省略 PG 复制、重试次数、服务端去重和多流路由。
\* 结清可证且交接持续可执行时最终转交。无法取证可永久停顿。
CONSTANT Fault
VARIABLES elected, owner, pending, phase, stale, proof
vars == <<elected, owner, pending, phase, stale, proof>>
Init ==
    /\ elected = "old" /\ owner = 1 /\ pending = FALSE
    /\ phase = "idle" /\ stale = FALSE /\ proof = FALSE
Open ==
    /\ owner = 1 /\ (elected # "sealed" \/ Fault = "lateOpen") /\ phase = "idle"
    /\ phase' = "ready" /\ pending' = (Fault # "mixed")
    /\ UNCHANGED <<elected, owner, stale, proof>>
Elect ==
    /\ elected = "old" /\ elected' = "new"
    /\ UNCHANGED <<owner, pending, phase, stale, proof>>
\* 候选换任后旧主仍能登记一批，直到同一持久域封住旧任期的新许可。
Seal ==
    /\ elected = "new" /\ elected' = "sealed"
    /\ UNCHANGED <<owner, pending, phase, stale, proof>>
Send ==
    /\ phase = "ready" /\ phase' = "sent"
    /\ stale' = (stale \/ owner # 1)
    /\ UNCHANGED <<elected, owner, pending, proof>>
Expire ==
    /\ phase = "sent" /\ phase' = "unknown"
    /\ pending' = (pending /\ Fault # "timeout")
    /\ UNCHANGED <<elected, owner, stale, proof>>
Exit ==
    /\ phase \in {"ready", "sent", "unknown"}
    /\ phase' = IF phase = "ready" THEN "stopped" ELSE "inflight"
    /\ pending' = (pending /\ Fault # "exit")
    /\ UNCHANGED <<elected, owner, stale, proof>>
Finish ==
    /\ phase \in {"sent", "unknown", "inflight"}
    /\ phase' \in {"stored", "absent"}
    /\ stale' = (stale \/ (phase' = "stored" /\ owner # 1))
    /\ UNCHANGED <<elected, owner, pending, proof>>
\* 终局可取得时才有该动作。未收到确认并不能推导没有写入。
Prove ==
    /\ ~proof /\ phase \in {"stopped", "absent", "stored"}
    /\ proof' = TRUE
    /\ UNCHANGED <<elected, owner, phase, pending, stale>>
Close ==
    /\ pending /\ proof /\ Fault # "stuck"
    /\ pending' = FALSE
    /\ UNCHANGED <<elected, owner, phase, stale, proof>>
Transfer ==
    /\ elected = "sealed" /\ owner = 1 /\ (~pending \/ Fault = "takeover")
    /\ owner' = 2
    /\ UNCHANGED <<elected, pending, phase, stale, proof>>
Next == Open \/ Elect \/ Seal \/ Send \/ Expire \/ Exit \/ Finish \/ Prove \/ Close \/ Transfer
Spec == Init /\ [][Next]_vars /\ WF_vars(Seal) /\ WF_vars(Close) /\ WF_vars(Transfer)
Exclusive == ~stale
Progress == (elected = "sealed" /\ (proof \/ phase = "idle")) ~> (owner = 2)
=============================================================================
