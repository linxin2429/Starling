--------------------------- MODULE SinkDelivery ---------------------------
\* rule-sink.md §3.2、4.2、5.1、7.1，rule.md §6.7、7.5。
\* services/rule/internal/{biz/sink/delivery,data/sink/permit,data/sink/accept}.go。
\* 双证据接管；新尝试核对试连与启用的凭据代；非幂等写出不明不能重发。
\* 一个已冻结的固定目标，两代凭据，至多两次尝试。省略适配器、密文和主动补偿。
EXTENDS Naturals
CONSTANT Fault
VARIABLES pub, handoff, target, tested, enabled, phase, lease, permit, effects, bad
vars == <<pub, handoff, target, tested, enabled, phase, lease, permit, effects, bad>>

Init ==
    /\ pub = FALSE /\ handoff = FALSE
    /\ target = 1 /\ tested = 0 /\ enabled = 0
    /\ phase = "ready" /\ lease = 0 /\ permit = 0
    /\ effects = 0 /\ bad = FALSE

RecordPub ==
    /\ pub' = TRUE
    /\ UNCHANGED <<handoff, target, tested, enabled, phase, lease, permit, effects, bad>>

TakeOver ==
    /\ handoff' = TRUE
    /\ UNCHANGED <<pub, target, tested, enabled, phase, lease, permit, effects, bad>>

\* 切换前先吊销旧代。成功试连只对其原组合有效。
Test ==
    /\ tested' = target
    /\ UNCHANGED <<pub, handoff, target, enabled, phase, lease, permit, effects, bad>>

Rotate ==
    /\ target = 1
    /\ target' = 2 /\ enabled' = 0
    /\ UNCHANGED <<pub, handoff, tested, phase, lease, permit, effects, bad>>

Enable ==
    /\ tested = target \/ (Fault = "staleTest" /\ tested > 0)
    /\ enabled' = target
    /\ UNCHANGED <<pub, handoff, target, tested, phase, lease, permit, effects, bad>>

Claim ==
    /\ phase = "ready" /\ lease < 2 /\ handoff /\ (pub \/ Fault = "noPubAck")
    /\ lease' = lease + 1 /\ phase' = "claimed"
    /\ UNCHANGED <<pub, handoff, target, tested, enabled, permit, effects, bad>>

Authorize ==
    /\ phase = "claimed" /\ enabled = target /\ permit = 0
    /\ permit' = target
    /\ UNCHANGED <<pub, handoff, target, tested, enabled, phase, lease, effects, bad>>

\* 再验许可后进入 SENDING。此前丢许可或未发送时失联，租约到期可另起尝试。
Start ==
    /\ phase = "claimed" /\ permit > 0 /\ permit = enabled
    /\ phase' = "sending"
    /\ bad' = (bad \/ ~pub \/ ~handoff \/ permit # tested)
    /\ UNCHANGED <<pub, handoff, target, tested, enabled, lease, permit, effects>>

Abandon ==
    /\ phase = "claimed"
    /\ phase' = "ready" /\ permit' = 0
    /\ UNCHANGED <<pub, handoff, target, tested, enabled, lease, effects, bad>>

\* effects 只供检查器观察。确认丢失或记账失败时，本地无法区分两个未知分支。
Write(result, applied) ==
    /\ phase = "sending"
    /\ result = "unknown" \/ (result = "ok" /\ applied) \/ (result = "refused" /\ ~applied)
    /\ effects' = IF applied THEN effects + 1 ELSE effects
    /\ phase' = CASE result = "ok" -> "success"
                  [] result = "refused" -> "ready"
                  [] OTHER -> "verify"
    /\ permit' = 0
    /\ UNCHANGED <<pub, handoff, target, tested, enabled, lease, bad>>

\* 不支持查询的目标可长期停在 verify。只有取得确定证据才可判未执行。
Recover ==
    /\ phase = "verify"
    /\ phase' = IF effects > 0 /\ Fault # "blindRetry" THEN "success" ELSE "ready"
    /\ UNCHANGED <<pub, handoff, target, tested, enabled, lease, permit, effects, bad>>

Next ==
    \/ RecordPub \/ TakeOver \/ Test \/ Rotate \/ Enable
    \/ Claim \/ Authorize \/ Start \/ Abandon \/ Recover
    \/ \E r \in {"ok", "refused", "unknown"}, a \in BOOLEAN : Write(r, a)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ pub \in BOOLEAN /\ handoff \in BOOLEAN /\ target \in {1, 2}
    /\ tested \in 0..2 /\ enabled \in 0..2 /\ lease \in 0..2 /\ permit \in 0..2
    /\ phase \in {"ready", "claimed", "sending", "verify", "success"}
    /\ effects \in 0..2 /\ bad \in BOOLEAN
AuthorizedStart == ~bad
AtMostOneEffect == effects <= 1
=============================================================================
