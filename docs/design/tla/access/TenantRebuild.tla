---------------------------- MODULE TenantRebuild ----------------------------
\* apigw §5.7、§6.2、ADR-0031，services/apigw/internal/data/lua/tenant_*.lua。
\* 两副本共享一个封禁表，两页分别有一个租户，事件可任意重投。
\* 标记同步后两页必须均有数据，合并不得倒退。省略跳变上限与批次大小。
EXTENDS Naturals
CONSTANTS GuardFinish, MaxVersion
Workers == 1..2
Empty == [k \in 1..2 |-> 0]
VARIABLES page, stale, synced, versions, highest
vars == <<page, stale, synced, versions, highest>>

Init ==
    /\ page = [w \in Workers |-> 0] /\ stale = {} /\ synced = FALSE
    /\ versions = Empty /\ highest = Empty

Begin(w) ==
    /\ page[w] = 0 /\ page' = [page EXCEPT ![w] = 1]
    /\ stale' = stale \ {w}
    /\ UNCHANGED <<synced, versions, highest>>

Merge(k, v) ==
    /\ versions' = [versions EXCEPT ![k] = IF MaxVersion /\ @ > v THEN @ ELSE v]
    /\ highest' = [highest EXCEPT ![k] = IF @ > v THEN @ ELSE v]

ReadPage(w, v) ==
    /\ page[w] \in 1..2 /\ Merge(page[w], v)
    /\ page' = [page EXCEPT ![w] = @ + 1]
    /\ UNCHANGED <<stale, synced>>

Event(k, v) ==
    /\ Merge(k, v)
    /\ UNCHANGED <<page, stale, synced>>

Finish(w) ==
    /\ page[w] = 3
    /\ synced' = (synced \/ ~GuardFinish \/ w \notin stale)
    /\ page' = [page EXCEPT ![w] = 0]
    /\ UNCHANGED <<stale, versions, highest>>

\* 全表丢失或 durable 缺口使旧代失效。stale 等价于各副本持有的代号与当前值不同。
Invalidate(loss) ==
    /\ stale' = Workers /\ synced' = FALSE
    /\ IF loss THEN /\ versions' = Empty /\ highest' = Empty
               ELSE UNCHANGED <<versions, highest>>
    /\ UNCHANGED page

Crash(w) ==
    /\ page' = [page EXCEPT ![w] = 0]
    /\ UNCHANGED <<stale, synced, versions, highest>>

Next ==
    \/ \E w \in Workers : Begin(w) \/ Finish(w) \/ Crash(w) \/ (\E v \in 1..2 : ReadPage(w, v))
    \/ \E k, v \in 1..2 : Event(k, v)
    \/ \E loss \in BOOLEAN : Invalidate(loss)
Spec == Init /\ [][Next]_vars
BothPagesPresent == synced => (\A k \in 1..2 : versions[k] > 0)
MonotoneMerge == versions = highest
=============================================================================
