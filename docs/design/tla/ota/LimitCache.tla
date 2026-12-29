----------------------------- MODULE LimitCache -----------------------------
\* p4-quota.md §5.2～5.3、§17.3。对应 pkg/quota 与 services/iam/internal/biz/quota.go。
\* 旧读取不能消除已送达的失效广播。单租户一个缓存、两次调整，不含主库回退和负缓存。
EXTENDS Naturals
CONSTANT MatchSequence
VARIABLES revision, invalidated, value, fresh, reading, seq
vars == <<revision, invalidated, value, fresh, reading, seq>>
Init ==
    /\ revision = 1 /\ invalidated = 0 /\ value = 0
    /\ fresh = FALSE /\ reading = 0 /\ seq = 0
Adjust ==
    /\ revision < 3 /\ revision' = revision + 1
    /\ UNCHANGED <<invalidated, value, fresh, reading, seq>>
\* 仅记录见过的最高失效版本。旧广播重放最多导致一次额外回源。
Invalidate(v) ==
    /\ v \in 2..revision /\ v > invalidated
    /\ invalidated' = v /\ fresh' = FALSE
    /\ UNCHANGED <<revision, value, reading, seq>>
Expire ==
    /\ fresh /\ fresh' = FALSE
    /\ UNCHANGED <<revision, invalidated, value, reading, seq>>
Get ==
    /\ ~fresh /\ reading = 0
    /\ reading' = revision /\ seq' = invalidated
    /\ UNCHANGED <<revision, invalidated, value, fresh>>
Reply ==
    /\ reading # 0 /\ value' = reading /\ reading' = 0
    /\ fresh' = (~MatchSequence \/ seq = invalidated)
    /\ UNCHANGED <<revision, invalidated, seq>>
Fail ==
    /\ reading # 0 /\ reading' = 0
    /\ UNCHANGED <<revision, invalidated, value, fresh, seq>>
Next == Adjust \/ Expire \/ Get \/ Reply \/ Fail \/ (\E v \in 2..3 : Invalidate(v))
Spec == Init /\ [][Next]_vars
FreshAfterInvalidation == fresh => value >= invalidated
=============================================================================
