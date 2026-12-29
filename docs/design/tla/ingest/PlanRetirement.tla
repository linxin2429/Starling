--------------------------- MODULE PlanRetirement ---------------------------
(***************************************************************************)
(* p3-ingest §3、§4、§8.1，p3-integration §4.5～4.7，ADR-0053。          *)
(* 实现 services/processor/internal/data/plan_{session,verify}.go，         *)
(* services/data/internal/data/pg/ingest_retire.go。                        *)
(* 同代同一位置同一阶段，一次候选代表已核对全部片的完整字节与资格。       *)
(* 首次发布后，包括跨清理迟到的发布在内，所有输出必须仍是原字节。         *)
(* 不模拟流损坏、摘要计算及租约时长，未决关闭可以永久阻塞。               *)
(***************************************************************************)
EXTENDS FiniteSets, Naturals
CONSTANT VerifyGuard
Workers == {"a", "b"}
VARIABLES local, head, sent, gc
vars == <<local, head, sent, gc>>

Init ==
    /\ local = [w \in Workers |-> <<"idle", "none">>]
    /\ head = "none" /\ sent = {} /\ gc = "open"

ReadGuard(w) ==
    /\ local[w][1] = "idle" /\ gc \in {"open", "intent"}
    /\ local' = [local EXCEPT ![w] = <<"read", "none">>]
    /\ UNCHANGED <<head, sent, gc>>

\* 即使旧写者迟到重建头，也只有本次条件写的赢家能决定该头的内容。
Choose(w) ==
    /\ local[w][1] = "read"
    /\ head' = IF head = "none" THEN w ELSE head
    /\ local' = [local EXCEPT ![w] = <<"selected", head'>>]
    /\ UNCHANGED <<sent, gc>>

Verify(w, v) ==
    /\ local[w] = <<"selected", v>>
    /\ VerifyGuard => gc \in {"open", "intent"}
    /\ local' = [local EXCEPT ![w] = <<"verified", v>>]
    /\ UNCHANGED <<head, sent, gc>>

Publish(w, v) ==
    /\ local[w] = <<"verified", v>>
    /\ sent' = sent \cup {v}
    /\ local' = [local EXCEPT ![w] = <<"idle", "none">>]
    /\ UNCHANGED <<head, gc>>

\* 在上述写入前后均可失去响应或退出。重试重新读边界，不能从校验槽恢复许可。
Reset(w) ==
    /\ local' = [local EXCEPT ![w] = <<"idle", "none">>]
    /\ UNCHANGED <<head, sent, gc>>

Retire ==
    /\ sent # {}
    /\ gc # "closed"
    /\ gc' = CASE gc = "open" -> "intent"
               [] gc = "intent" -> "advanced"
               [] gc = "advanced" -> "closed"
    /\ UNCHANGED <<local, head, sent>>

Purge ==
    /\ gc = "closed" /\ head' = "none"
    /\ UNCHANGED <<local, sent, gc>>

Next ==
    \/ Retire \/ Purge
    \/ \E w \in Workers : ReadGuard(w) \/ Choose(w) \/ Reset(w)
         \/ \E v \in Workers : Verify(w, v) \/ Publish(w, v)

Spec == Init /\ [][Next]_vars
StableBytes == Cardinality(sent) <= 1
=============================================================================
