----------------------------- MODULE QuotaAlert -----------------------------
\* p4-quota.md §9.4、§10.3、§17.2。对应 services/data/server/leader.go 的用量采样（设计阶段）。
\* 两个 leader 可反复提交同一窗口。相同窗口只发一次，高位回落时只发一个解除样本。
\* 单租户单范围，取四个窗口。省略缺列、报警策略、实际投递和时间延迟。
EXTENDS Naturals, FiniteSets
CONSTANT CheckWindow
VARIABLES last, watching, sent, writes, pending
vars == <<last, watching, sent, writes, pending>>
Value == <<90, 81, 80, 79>>
Init ==
    /\ last = 0 /\ watching = FALSE /\ sent = {} /\ writes = 0
    /\ pending = [p \in {1,2} |-> 0]

Read(p) ==
    /\ last < 4 /\ pending[p] = 0
    /\ pending' = [pending EXCEPT ![p] = last + 1]
    /\ UNCHANGED <<last, watching, sent, writes>>
Crash(p) ==
    /\ pending[p] # 0 /\ pending' = [pending EXCEPT ![p] = 0]
    /\ UNCHANGED <<last, watching, sent, writes>>

\* 旧 leader 可能在新 leader 连续推进后才提交。样本和 watching 的推进同事务提交。
Commit(p) ==
    /\ pending[p] # 0 /\ pending' = [pending EXCEPT ![p] = 0]
    /\ LET w == pending[p] IN
       IF CheckWindow /\ w <= last
       THEN UNCHANGED <<last, watching, sent, writes>>
       ELSE /\ last' = w
            /\ watching' = (Value[w] > 80)
            /\ IF watching \/ Value[w] > 80
               THEN /\ sent' = sent \cup {w} /\ writes' = writes + 1
               ELSE UNCHANGED <<sent, writes>>
Next == \E p \in {1,2} : Read(p) \/ Commit(p) \/ Crash(p)
Spec == Init /\ [][Next]_vars
OncePerWindow == writes = Cardinality(sent) /\ sent = (1..last) \intersect {1, 2, 3}
=============================================================================
