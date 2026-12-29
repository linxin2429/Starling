----------------------------- MODULE SchemaRequests --------------------------
(***************************************************************************)
(* data §6.5、§7.2。实现 services/data/internal/data/pg/requests.go。       *)
(* 同一表的旧请求完成时，新请求必须仍然待办。允许迟到答复和换主重试。     *)
(* 只看序号与状态提交，省略 DDL 内容、审计和退避时间。                    *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT CompareRequest
VARIABLES request, handled, claimed, state
vars == <<request, handled, claimed, state>>
Init == request = 1 /\ handled = 0 /\ claimed = {} /\ state = "pending"
Request ==
    /\ request < 2 /\ request' = request + 1 /\ state' = "pending"
    /\ UNCHANGED <<handled, claimed>>
Claim ==
    /\ state = "pending" /\ claimed' = claimed \cup {request}
    /\ UNCHANGED <<request, handled, state>>
Complete(n) ==
    /\ n > handled /\ handled' = n
    /\ state' \in IF CompareRequest /\ n < request THEN {"pending"} ELSE {"done", "failed"}
    /\ claimed' = claimed \ {n} /\ UNCHANGED request
Lose(n) ==
    /\ claimed' = claimed \ {n}
    /\ UNCHANGED <<request, handled, state>>
Next == Request \/ Claim \/ \E n \in claimed : Complete(n) \/ Lose(n)
Spec == Init /\ [][Next]_vars
NoLostRequest == (state = "pending") <=> (handled < request)
=============================================================================
