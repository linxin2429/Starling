----------------------------- MODULE Quorum -----------------------------
\* rule-control.md §1。pkg/ruleengine/resume.go、services/rule/internal/data/workflow。
\* 三路，两种证据。甲只等受理，乙等业务成功，丙最终失败。回执可乱序重投。
\* PG 串行化后分支事实与游标持久；退出丢失通知，由扫描收尾。省略嵌套及结果值。
EXTENDS Naturals, FiniteSets
CONSTANTS K, Fault
B == 1..3
VARIABLES rev, votes, due, seal, outputs, late
vars == <<rev, votes, due, seal, outputs, late>>
Qualified == {b \in B : (b = 1 /\ rev[b] > 0) \/ (b = 2 /\ rev[b] = 2)}
Known == rev[1] > 0 /\ rev[2] = 2 /\ rev[3] = 2
Init ==
    /\ rev = [b \in B |-> 0] /\ votes = {} /\ due = FALSE
    /\ seal = "open" /\ outputs = 0 /\ late = {}

\* 截止先取得行锁时，后续回执只能补记。达到门槛后冻结选票，不让后续失败改口。
Receive(b, r) ==
    /\ IF seal # "open" \/ due THEN
          /\ late' = late \cup {<<b,r>>}
          /\ UNCHANGED <<rev, votes>>
       ELSE
          /\ rev' = [rev EXCEPT ![b] = IF r > @ THEN r ELSE @]
          /\ votes' = IF b = 1 \/ (b = 2 /\ r = 2) \/ Fault = "accept"
                       THEN votes \cup {b} ELSE votes
          /\ UNCHANGED late
    /\ UNCHANGED <<seal, outputs, due>>

Deadline ==
    /\ due' = TRUE
    /\ UNCHANGED <<rev, votes, seal, outputs, late>>

Ready == Cardinality(votes) >= K \/ Known \/ due
Close ==
    /\ Ready /\ Fault # "lost"
    /\ seal = "open" \/ Fault = "again"
    /\ seal' = IF Cardinality(votes) >= K THEN "pass"
               ELSE IF ~Known THEN "unknown" ELSE "partial"
    /\ outputs' = outputs + 1
    /\ UNCHANGED <<rev, votes, due, late>>

Next == Deadline \/ Close \/ \E b \in B, r \in 1..2 : Receive(b,r)
Spec == Init /\ [][Next]_vars /\ WF_vars(Close)
TypeOK ==
    /\ rev \in [B -> 0..2] /\ votes \subseteq B /\ due \in BOOLEAN
    /\ outputs \in Nat /\ late \subseteq (B \X (1..2))
    /\ seal \in {"open","pass","partial","unknown"}
OneExit ==
    /\ outputs <= 1
    /\ (seal = "pass" => Cardinality(Qualified) >= K)
    /\ (seal = "partial" => Known /\ Cardinality(Qualified) \in 1..(K-1))
    /\ (seal = "unknown" => ~Known /\ Cardinality(Qualified) < K)
Closed == (due \/ Known \/ Cardinality(Qualified) >= K) ~> (seal # "open")
=============================================================================
