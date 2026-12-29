-------------------------- MODULE WaitCutover --------------------------
\* rule.md §5.3、§6.2。catalog/activation.go、workflow/waits.go、workflow/evaluate.go。
\* 切换已提交，一个对象一个旧等待。0 为 T 前，1 为 T 及以后。省略登记证明和真实租期。
EXTENDS Naturals
CONSTANT Fault
VARIABLES due, reuse, now, selected, settledAt, result
vars == <<due, reuse, now, selected, settledAt, result>>
Init ==
    /\ due \in 0..1 /\ reuse \in BOOLEAN /\ now = 0 /\ selected = 2 /\ settledAt = 2
    /\ result = IF ~reuse /\ (due = 1 \/ Fault = "early") THEN "discard" ELSE "pending"
Switch ==
    /\ now = 0 /\ now' = 1
    /\ UNCHANGED <<due, reuse, selected, settledAt, result>>
Select ==
    /\ due <= now /\ result = "pending" /\ selected = 2
    /\ selected' = now
    /\ UNCHANGED <<due, reuse, now, settledAt, result>>
Handle ==
    /\ selected # 2 /\ result = "pending" /\ Fault # "lost"
    /\ selected' = 2
    /\ result' = IF selected # now /\ Fault # "unchecked" THEN "pending"
                  ELSE IF reuse \/ selected = 0 \/ Fault = "stale" THEN "settled" ELSE "discard"
    /\ settledAt' = IF result' = "settled" THEN now ELSE settledAt
    /\ UNCHANGED <<due, reuse, now>>
Spec == Init /\ [][Switch \/ Select \/ Handle]_vars /\ WF_vars(Select) /\ WF_vars(Handle)
TypeOK == due \in 0..1 /\ reuse \in BOOLEAN /\ now \in 0..1 /\ selected \in 0..2 /\ settledAt \in 0..2
CorrectBand ==
    /\ result = "settled" => (reuse \/ settledAt = 0)
    /\ result = "discard" => ~reuse /\ (now = 1 \/ due = 1)
Drained == (due <= now) ~> (result # "pending")
=========================================================================
