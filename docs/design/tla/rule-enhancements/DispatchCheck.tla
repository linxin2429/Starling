--------------------------- MODULE DispatchCheck ---------------------------
\* rule-control.md §2、4，rule-authoring.md §7。services/rule/internal/data/workflow。
\* 一个意图，检修开始与结束、一次权限或目标代变化可与准备交错。
\* 核对本地主库已知事实至签发，省略远端在途许可、供应商和物理执行。
EXTENDS Naturals
CONSTANT Fault
VARIABLES shift, epoch, due, checked, outcome, unsafe
vars == <<shift, epoch, due, checked, outcome, unsafe>>
Init ==
    /\ shift = 0 /\ epoch = 1 /\ due = FALSE /\ checked = FALSE /\ outcome = "pending" /\ unsafe = FALSE

Calendar ==
    /\ shift < 2 /\ shift' = shift + 1
    /\ UNCHANGED <<epoch, due, checked, outcome, unsafe>>
Replace ==
    /\ epoch' = 2 /\ UNCHANGED <<shift, due, checked, outcome, unsafe>>
Expire ==
    /\ due' = TRUE /\ UNCHANGED <<shift, epoch, checked, outcome, unsafe>>
Prepare ==
    /\ outcome = "pending" /\ epoch = 1 /\ shift = 0 /\ ~due
    /\ checked' = TRUE /\ UNCHANGED <<shift, epoch, due, outcome, unsafe>>
Crash ==
    /\ checked' = FALSE /\ UNCHANGED <<shift, epoch, due, outcome, unsafe>>

Valid == shift = 0 /\ epoch = 1 /\ ~due
Finish ==
    /\ outcome = "pending" /\ (checked \/ ~Valid) /\ Fault # "lost"
    /\ outcome' = IF checked /\ (Valid \/ Fault = "cached" \/
                         (Fault = "reset" /\ shift = 2 /\ epoch = 1 /\ ~due))
                  THEN "issued" ELSE "blocked"
    /\ unsafe' = (outcome' = "issued" /\ ~Valid)
    /\ UNCHANGED <<shift, epoch, due, checked>>

Next == Calendar \/ Replace \/ Expire \/ Prepare \/ Crash \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(Finish)
TypeOK ==
    /\ shift \in 0..2 /\ epoch \in 1..2 /\ due \in BOOLEAN /\ checked \in BOOLEAN
    /\ outcome \in {"pending","issued","blocked"} /\ unsafe \in BOOLEAN
Fresh == ~unsafe
Drained == (~Valid) ~> (outcome # "pending")
=============================================================================
