---------------------------- MODULE GatewayReplay ----------------------------
\* apigw §5.5、§6.3、§12，services/apigw/internal/biz/idempotency.go 与
\* services/apigw/internal/data/lua/idempotency.lua。两个副本竞争同一幂等键。
\* 旧请求不能覆盖新占位，已记录的未知结果在有效期内不得重发。
\* 不假设进程崩溃后可以保证只执行一次，不展开预算和转码。
EXTENDS Naturals
CONSTANTS CheckOwner, MarkUnknown
Calls == 1..2
VARIABLES phase, owner, record, overrode, blocked, forwarded
vars == <<phase, owner, record, overrode, blocked, forwarded>>

Init ==
    /\ phase = [i \in Calls |-> "ready"] /\ owner = 0 /\ record = "empty"
    /\ overrode = FALSE /\ blocked = FALSE /\ forwarded = FALSE

Acquire(i) ==
    /\ phase[i] = "ready" /\ record = "empty"
    /\ phase' = [phase EXCEPT ![i] = "sent"]
    /\ owner' = i /\ record' = "pending"
    /\ forwarded' = (forwarded \/ blocked)
    /\ UNCHANGED <<overrode, blocked>>

\* 超时有两种结果，调用者看不到其差异。未写出或明确回滚可以释放。
Outcome(i, result) ==
    /\ phase[i] = "sent"
    /\ phase' = [phase EXCEPT ![i] = result]
    /\ UNCHANGED <<owner, record, overrode, blocked, forwarded>>

Finish(i) ==
    /\ phase[i] \in {"done", "hidden", "rollback", "unknownApplied", "unknownLost"}
    /\ phase' = [phase EXCEPT ![i] = "ended"]
    /\ IF CheckOwner /\ owner # i
          THEN UNCHANGED <<owner, record, overrode, blocked>>
          ELSE LET unclear == phase[i] \in {"unknownApplied", "unknownLost"}
                   release == phase[i] = "rollback" \/ (unclear /\ ~MarkUnknown)
               IN /\ owner' = IF release THEN 0 ELSE i
                  /\ record' = CASE release -> "empty"
                                 [] unclear -> "unknown"
                                 [] OTHER -> phase[i]
                  /\ overrode' = (overrode \/ owner \in (Calls \ {i}))
                  /\ blocked' = unclear
    /\ UNCHANGED forwarded

Expiry ==
    /\ record # "empty" /\ record' = "empty" /\ owner' = 0 /\ blocked' = FALSE
    /\ UNCHANGED <<phase, overrode, forwarded>>

Crash(i) ==
    /\ phase[i] # "ended" /\ phase' = [phase EXCEPT ![i] = "ended"]
    /\ UNCHANGED <<owner, record, overrode, blocked, forwarded>>

Next ==
    \/ Expiry
    \/ \E i \in Calls : Acquire(i) \/ Finish(i) \/ Crash(i)
    \/ \E i \in Calls, r \in {"done", "hidden", "rollback", "unknownApplied", "unknownLost"} : Outcome(i, r)
Spec == Init /\ [][Next]_vars
OwnerIsolation == ~overrode
UnknownStopsRetry == ~forwarded
=============================================================================
