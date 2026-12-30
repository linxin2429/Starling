------------------------------ MODULE Restore ------------------------------
\* p3-ingest §3.2～3.3；processor/internal/data/plan_session.go。
\* 位置已通过身份检查。只建模一次恢复和并发退休；重复投递、跨批释放由 BatchGuard 检查。
\* 相同内容的本地候选与读回副本用不同名字表示。省略摘要算法、时长和具体协议。
EXTENDS Naturals
CONSTANTS ReadAgain, SameBuffer, RequireProof
VARIABLES retired, proof, step, selected, published
vars == <<retired, proof, step, selected, published>>
Init ==
    /\ retired = FALSE /\ proof \in BOOLEAN /\ step = "open"
    /\ selected = "none" /\ published = "none"
Retire ==
    /\ ~retired /\ retired' = TRUE
    /\ UNCHANGED <<proof, step, selected, published>>
Read ==
    /\ step = "open"
    /\ IF retired
          THEN /\ step' = "missing" /\ UNCHANGED selected
          ELSE /\ step' = "chosen" /\ selected' \in {"local", "reread"}
    /\ UNCHANGED <<retired, proof, published>>
Check ==
    /\ step = "chosen"
    /\ step' \in IF retired THEN {"retry"} ELSE {"verified", "retry"}
    /\ UNCHANGED <<retired, proof, selected, published>>
Finish ==
    /\ step = "verified" /\ step' = "sent"
    /\ published' = IF SameBuffer THEN selected ELSE "local"
    /\ UNCHANGED <<retired, proof, selected>>
Recover ==
    /\ step = "missing"
    /\ step' \in IF ~ReadAgain THEN {"invalid"}
                 ELSE IF proof \/ ~RequireProof THEN {"finished","retry"} ELSE {"invalid","retry"}
    /\ UNCHANGED <<retired, proof, selected, published>>
Next == Retire \/ Read \/ Check \/ Finish \/ Recover
Spec == Init /\ [][Next]_vars
VerifiedBytes == step = "sent" => published = selected
NoFalsePoison == proof => step # "invalid"
NoUnprovenAck == step = "finished" => proof /\ retired
=============================================================================
