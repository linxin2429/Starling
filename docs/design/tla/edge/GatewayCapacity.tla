-------------------------- MODULE GatewayCapacity -------------------------
\* p4-gateway §5.3～5.4，services/device/internal/biz（计划 GW-2）。
\* 同一网关只剩一个空位，两个事务不能超挂；删除后不能残留子设备。
\* 省略其他网关、批量和限额下调。持有网关行锁时计数和写入连续。
EXTENDS FiniteSets, Naturals
CONSTANTS LockGateway, Recheck
VARIABLES attached, passed, deleting, listed, alive
vars == <<attached, passed, deleting, listed, alive>>
Children == {1, 2}

Init == /\ attached = {} /\ passed = {}
        /\ deleting = FALSE /\ listed = {} /\ alive = TRUE

Count(i) ==
    /\ alive /\ i \notin attached \cup passed
    /\ (~LockGateway \/ passed = {}) /\ Cardinality(attached) < 1
    /\ passed' = passed \cup {i}
    /\ UNCHANGED <<attached, deleting, listed, alive>>

Attach(i) ==
    /\ i \in passed /\ alive
    /\ attached' = attached \cup {i}
    /\ passed' = passed \ {i}
    /\ UNCHANGED <<deleting, listed, alive>>

Rollback ==
    /\ passed # {} /\ passed' = {}
    /\ UNCHANGED <<attached, deleting, listed, alive>>

List ==
    /\ alive /\ ~deleting
    /\ deleting' = TRUE /\ listed' = attached
    /\ UNCHANGED <<attached, passed, alive>>

Delete ==
    /\ deleting /\ passed = {}
    /\ IF Recheck /\ ~(attached \subseteq listed)
       THEN UNCHANGED <<alive, attached>>
       ELSE /\ alive' = FALSE /\ attached' = attached \ listed
    /\ deleting' = FALSE
    /\ UNCHANGED <<listed, passed>>

Next == List \/ Delete \/ Rollback \/ (\E i \in Children : Count(i) \/ Attach(i))
Spec == Init /\ [][Next]_vars
WithinLimit == Cardinality(attached) <= 1
DetachedOnDelete == ~alive => attached = {}
=============================================================================
