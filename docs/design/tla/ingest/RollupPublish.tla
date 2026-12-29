---------------------------- MODULE RollupPublish ----------------------------
(***************************************************************************)
(* p3-data §7.2～7.4，ADR-0051。实现 services/data/internal/data/pg/ 的      *)
(* rollup_{window,batch,manifest}.go。                                      *)
(* 一个窗口两代、每代两页。已发布代完整，修复到期后不得新发布旧目标。     *)
(* 一次新事故把同一窗口的 repair_seq 推高。页号代表已校验的唯一对象，      *)
(* 不模拟对象损坏与授权。各代独立写 TDengine，超时请求仍然可能迟到。       *)
(***************************************************************************)
EXTENDS Naturals
CONSTANTS CheckManifest, CheckTarget
Pages == {1, 2}
VARIABLES target, gen, sealed, staged, pending, written, confirmed, visible, obsolete
vars == <<target, gen, sealed, staged, pending, written, confirmed, visible, obsolete>>
Init ==
    /\ target = 1 /\ gen = 0 /\ sealed = FALSE
    /\ staged = {} /\ pending = {} /\ written = {} /\ confirmed = {}
    /\ visible = 0 /\ obsolete = FALSE
Repair ==
    /\ target = 1 /\ target' = 2
    /\ UNCHANGED <<gen, sealed, staged, pending, written, confirmed, visible, obsolete>>
Claim ==
    /\ target > gen /\ gen' = target /\ sealed' = FALSE /\ staged' = {}
    /\ UNCHANGED <<target, pending, written, confirmed, visible, obsolete>>
Stage ==
    /\ gen > 0 /\ target = gen /\ ~sealed
    /\ staged' = IF staged = {} THEN {1} ELSE Pages
    /\ sealed' = (staged' = Pages)
    /\ UNCHANGED <<target, gen, pending, written, confirmed, visible, obsolete>>
Send(p) ==
    /\ <<gen, p>> \notin confirmed
    /\ pending' = pending \cup {<<gen, p>>}
    /\ UNCHANGED <<target, gen, sealed, staged, written, confirmed, visible, obsolete>>

\* 失败、已写丢确认、已写且租约有效分别影响待处理请求、物理行和 PG 完成位。
Resolve(k) ==
    /\ pending' = pending \ {k}
    /\ written' \in {written, written \cup {k}}
    /\ confirmed' \in IF k[1] = gen /\ k \in written' THEN {confirmed, confirmed \cup {k}}
                      ELSE {confirmed}
    /\ UNCHANGED <<target, gen, sealed, staged, visible, obsolete>>
AllPages(g) == {g} \X Pages
Publish ==
    /\ sealed /\ visible # gen
    /\ CheckTarget => target = gen
    /\ CheckManifest => AllPages(gen) \subseteq confirmed
    /\ visible' = gen /\ obsolete' = (obsolete \/ target # gen)
    /\ UNCHANGED <<target, gen, sealed, staged, pending, written, confirmed>>
Next ==
    \/ Repair \/ Claim \/ Stage \/ Publish
    \/ \E p \in staged : Send(p)
    \/ \E k \in pending : Resolve(k)
Spec == Init /\ [][Next]_vars
CompleteGeneration == visible # 0 => AllPages(visible) \subseteq (written \cap confirmed)
NoStalePublish == ~obsolete
=============================================================================
