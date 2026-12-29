-------------------------- MODULE AccountAdmission ---------------------------
\* iam.md §6.1、§7.2。services/iam/internal/biz/auth_login.go。
\* 一个用户、两次并发申请、一个会话名额。锁定与需改密是叠加状态。
\* 目标：事务外通过的申请仍要服从锁内的用户状态，入库与清退旧会话共同遵守上限。
\* 省略租户策略变化、失败计数的产生过程、身份材料及下游失效传播。
EXTENDS Naturals, FiniteSets
CONSTANTS Revalidate, LockedCount
Requests == {1, 2}
VARIABLES account, locked, generation, mustChange, prepared, used, active, rejectedAtCommit
vars == <<account, locked, generation, mustChange, prepared, used, active, rejectedAtCommit>>

Init ==
    /\ account = "enabled" /\ locked = FALSE
    /\ generation = 1 /\ mustChange = FALSE
    /\ prepared = [i \in Requests |-> [version |-> 0, seen |-> {}]]
    /\ used = {} /\ active = {} /\ rejectedAtCommit = FALSE

Ready == account = "enabled" /\ ~locked /\ ~mustChange
Check(i) ==
    /\ i \notin used /\ Ready
    /\ prepared' = [prepared EXCEPT ![i] = [version |-> generation, seen |-> active]]
    /\ UNCHANGED <<account, locked, generation, mustChange, used, active, rejectedAtCommit>>

Issue(i) ==
    LET ok == Ready /\ prepared[i].version = generation
        retire == IF LockedCount THEN active ELSE prepared[i].seen
    IN
    /\ i \notin used /\ prepared[i].version > 0
    /\ ok \/ ~Revalidate
    /\ active' = (active \ retire) \cup {i}
    /\ used' = used \cup {i}
    /\ rejectedAtCommit' = ~ok
    /\ UNCHANGED <<account, locked, generation, mustChange, prepared>>

Admin ==
    /\ account # "deleted"
    /\ account' \in {"disabled", "enabled", "deleted"} \ {account}
    /\ active' = {}
    /\ UNCHANGED <<locked, generation, mustChange, prepared, used, rejectedAtCommit>>

Reset ==
    /\ account = "enabled" /\ generation = 1
    /\ generation' = 2 /\ mustChange' = TRUE /\ active' = {}
    /\ UNCHANGED <<account, locked, prepared, used, rejectedAtCommit>>

\* 改密后建立的新会话占一个名额，编号 3，与普通申请区分。
Change ==
    /\ account = "enabled" /\ ~locked /\ mustChange
    /\ mustChange' = FALSE /\ generation' = 3 /\ active' = {3}
    /\ UNCHANGED <<account, locked, prepared, used, rejectedAtCommit>>

ToggleLock ==
    /\ account = "enabled"
    /\ locked' = ~locked
    /\ UNCHANGED <<account, generation, mustChange, prepared, used, active, rejectedAtCommit>>

Next ==
    \/ Admin \/ Reset \/ Change \/ ToggleLock
    \/ \E i \in Requests : Check(i) \/ Issue(i)
Spec == Init /\ [][Next]_vars
AdmissionValid == ~rejectedAtCommit /\ (account # "enabled" => active = {})
SessionBound == Cardinality(active) <= 1
=============================================================================
