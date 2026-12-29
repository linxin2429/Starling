------------------------------ MODULE SDKOutbox ------------------------------
\* device-sdk §6.1–6.3、§7。sdk/device-go/run.go 与 internal/outbox/{pump,reply}.go。
\* 单客户端一条要求应答的 QoS1 上报，两阶段结束可重入 Run。省略实际退避、
\* 限速、3.1.1 隔离。仅在订阅后发包，断线与重试不得抹掉已持久化的事实。
EXTENDS Naturals
CONSTANTS WaitSubscription, KeepReceipt, ConsumeAbandon
VARIABLES conn, abandoned, graceUsed, twice, msg, committed, confirmed, retries, premature
vars == <<conn, abandoned, graceUsed, twice, msg, committed, confirmed, retries, premature>>

Init ==
    /\ conn = "stopped" /\ abandoned = FALSE /\ graceUsed = FALSE /\ twice = FALSE
    /\ msg = "queued" /\ committed = FALSE /\ confirmed = FALSE
    /\ retries = 0 /\ premature = FALSE

Move(to) ==
    /\ conn' = to
    /\ UNCHANGED <<abandoned, graceUsed, twice, msg, committed, confirmed, retries, premature>>

Reconnect ==
    \/ conn \in {"stopped", "backoff"} /\ Move("connecting")
    \/ conn = "connecting" /\ Move("subscribing")
    \/ conn = "subscribing" /\ Move("online")
    \/ conn \in {"connecting", "subscribing"} /\ Move("backoff")
    \/ conn \in {"connecting", "backoff"} /\ Move("drain")
    \/ conn = "drain" /\ Move("stopped")

Abandon ==
    /\ conn = "connecting"
    /\ conn' = "backoff" /\ abandoned' = TRUE /\ graceUsed' = FALSE
    /\ UNCHANGED <<twice, msg, committed, confirmed, retries, premature>>

Expire ==
    /\ abandoned /\ abandoned' = FALSE
    /\ UNCHANGED <<conn, graceUsed, twice, msg, committed, confirmed, retries, premature>>

Disconnect(cause) ==
    /\ conn \in {"online", "subscribing"}
    /\ LET kick == cause = "takeover"
           retry == kick /\ abandoned
       IN /\ conn' = IF cause = "stop" \/ (kick /\ ~retry) THEN "drain" ELSE "backoff"
          /\ abandoned' = (abandoned /\ ~(kick /\ ConsumeAbandon))
          /\ twice' = (twice \/ (retry /\ graceUsed))
          /\ graceUsed' = (graceUsed \/ retry)
    /\ msg' = IF msg = "written" THEN "queued" ELSE msg
    /\ UNCHANGED <<committed, confirmed, retries, premature>>

Write ==
    /\ msg = "queued"
    /\ (conn = "online" \/ (~WaitSubscription /\ conn = "subscribing"))
    /\ msg' = "written" /\ premature' = (conn # "online")
    /\ UNCHANGED <<conn, abandoned, graceUsed, twice, committed, confirmed, retries>>

\* 断线与否定确认都可引起同字节重试，后续尝试失败不能撤回首次确认。
PubAck(ok) ==
    /\ msg = "written" /\ conn = "online"
    /\ msg' = IF ok THEN "waiting" ELSE "queued"
    /\ committed' = (ok \/ (KeepReceipt /\ committed))
    /\ confirmed' = (confirmed \/ ok)
    /\ UNCHANGED <<conn, abandoned, graceUsed, twice, retries, premature>>

Reply(retry) ==
    /\ msg = "waiting" /\ conn = "online"
    /\ IF retry /\ retries < 3
          THEN /\ msg' = "queued" /\ retries' = retries + 1
          ELSE /\ msg' = "done" /\ UNCHANGED retries
    /\ UNCHANGED <<conn, abandoned, graceUsed, twice, committed, confirmed, premature>>

Cancel ==
    /\ msg # "done" /\ msg' = "done"
    /\ UNCHANGED <<conn, abandoned, graceUsed, twice, committed, confirmed, retries, premature>>

Next ==
    \/ Reconnect \/ Abandon \/ Expire \/ Write \/ Cancel
    \/ \E cause \in {"takeover", "stop", "network"} : Disconnect(cause)
    \/ \E ok \in BOOLEAN : PubAck(ok) \/ Reply(ok)

Spec == Init /\ [][Next]_vars
AfterSubAck == ~premature
ReceiptSurvives == confirmed => committed
OneGraceRetry == ~twice
=============================================================================
