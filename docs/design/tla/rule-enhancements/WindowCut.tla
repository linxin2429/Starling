---------------------------- MODULE WindowCut ----------------------------
\* rule-streaming.md §1～3。services/data/internal、services/rule/internal/biz/workflow 拟增。
\* 一次泵启动，两个证据片，第二片可能含反证或缺测。首片也可最后到。
\* 提交前退出等于无变化，提交回应丢失可重交。省略镜像生成和采样间隔运算。
EXTENDS Naturals
CONSTANT Fault
Pages == {1, 2}
VARIABLES truth, pages, due, expired, verdict, actions
vars == <<truth, pages, due, expired, verdict, actions>>

Init ==
    /\ truth \in {"low", "reached", "gap"}
    /\ pages = {} /\ due = FALSE /\ expired = FALSE /\ verdict = "open" /\ actions = 0

Page(i) ==
    /\ pages' = pages \cup {i}
    /\ UNCHANGED <<truth, due, expired, verdict, actions>>

Wake ==
    /\ due' = TRUE
    /\ UNCHANGED <<truth, pages, expired, verdict, actions>>

Ready == due /\ (pages = Pages \/ (Fault = "early" /\ 1 \in pages))
Decide ==
    /\ verdict = "open" /\ (Ready \/ expired)
    /\ Fault # "lostScan"
    /\ verdict' = IF expired THEN "unknown"
                  ELSE IF 2 \notin pages THEN "alarm"
                  ELSE CASE truth = "reached" -> "veto"
                         [] truth = "gap" /\ Fault # "missing" -> "unknown"
                         [] OTHER -> "alarm"
    /\ actions' = IF verdict' = "alarm" THEN 1 ELSE 0
    /\ UNCHANGED <<truth, pages, due, expired>>

Expire ==
    /\ verdict = "open" /\ expired' = TRUE
    /\ UNCHANGED <<truth, pages, due, verdict, actions>>

Correct ==
    /\ verdict = "alarm"
    /\ actions' = IF Fault = "replay" THEN actions + 1 ELSE actions
    /\ UNCHANGED <<truth, pages, due, expired, verdict>>

Next == Wake \/ Expire \/ Decide \/ Correct \/ \E i \in Pages : Page(i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Decide)
TypeOK ==
    /\ pages \subseteq Pages /\ due \in BOOLEAN /\ expired \in BOOLEAN
    /\ verdict \in {"open","alarm","veto","unknown"} /\ actions \in Nat
CompleteEvidence ==
    /\ (verdict = "alarm" => due /\ pages = Pages /\ truth = "low" /\ ~expired)
    /\ (verdict = "veto" => truth = "reached" /\ pages = Pages)
    /\ actions = IF verdict = "alarm" THEN 1 ELSE 0
Settled == ((due /\ pages = Pages) \/ expired) ~> (verdict # "open")
=============================================================================
