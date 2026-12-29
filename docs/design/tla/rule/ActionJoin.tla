----------------------------- MODULE ActionJoin ---------------------------
\* rule.md §6.7、7.4～7.5。pkg/ruleengine/resume.go、services/rule/internal/data/workflow/transition.go。
\* 已选两分支，甲等受理，乙等终态成功。迟到回证不得撤回已满足的条件或重复创建后继。
\* 只取 ALL_SUCCESS，省略失败出口、授权撤销、持久化期限与人工操作。
EXTENDS Naturals
CONSTANT Fault
Branches == {"A", "B"}
VARIABLES facts, revision, gates, released
vars == <<facts, revision, gates, released>>

Init ==
    /\ facts = {} /\ revision = [b \in Branches |-> 0]
    /\ gates = {} /\ released = 0

\* 第一修订已受理，甲第二修订证实业务失败，乙第二修订证实业务成功。
\* 带有受理时间的较新结果也能证明已受理。
Record(b, r) ==
    /\ facts' = facts \cup {<<b, r>>}
    /\ UNCHANGED <<revision, gates, released>>

Apply(b, r) ==
    /\ <<b, r>> \in facts
    /\ r > revision[b]
    /\ revision' = [revision EXCEPT ![b] = r]
    /\ gates' = IF b = "A" \/ r = 2 \/ Fault = "acceptAll" THEN gates \cup {b} ELSE gates
    /\ released' = IF gates' = Branches /\ (gates # Branches \/ Fault = "reapply")
                   THEN released + 1 ELSE released
    /\ UNCHANGED facts

Next ==
    \E b \in Branches, r \in {1, 2} : Record(b, r) \/ Apply(b, r)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ facts \subseteq (Branches \X {1, 2}) /\ revision \in [Branches -> 0..2]
    /\ gates \subseteq Branches /\ released \in Nat
JoinOnce ==
    /\ released <= 1
    /\ (released > 0) = (revision["A"] > 0 /\ revision["B"] = 2)
=============================================================================
