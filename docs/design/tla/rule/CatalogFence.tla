-------------------------- MODULE CatalogFence ---------------------------
\* rule.md §6.1～6.3、7.1～7.2。services/rule/internal/{biz/catalog/selection,data/activation}.go。
\* 新增绑定首次命中的时刻必须严格排除在所有旧目录的负匹配范围外。
\* 两副本一次发布，草稿与预检折叠为准备状态，省略编译、真实时钟、范围同步和授权。
EXTENDS Naturals
CONSTANT Fault
Replicas == {1, 2}
Events == {2, 3}
VARIABLES prepared, task, horizon, cut, lease, misses, hits
vars == <<prepared, task, horizon, cut, lease, misses, hits>>

Init ==
    /\ prepared = {} /\ task = "preparing"
    /\ horizon = 0 /\ cut = 0
    /\ lease = [i \in Replicas |-> 0]
    /\ misses = {} /\ hits = {}

Prepare(i) ==
    /\ task = "preparing"
    /\ prepared' = prepared \cup {i}
    /\ UNCHANGED <<task, horizon, cut, lease, misses, hits>>

Cancel ==
    /\ task = "preparing"
    /\ task' = "canceled"
    /\ UNCHANGED <<prepared, horizon, cut, lease, misses, hits>>

\* 与续约竞争同一目录锁。2 表示最早可切换时刻，H 可能更晚。
Publish ==
    /\ task = "preparing" /\ prepared = Replicas
    /\ task' = "scheduled"
    /\ cut' = IF horizon > 2 /\ Fault # "ignoreH" THEN horizon ELSE 2
    /\ UNCHANGED <<prepared, horizon, lease, misses, hits>>

\* 旧快照的 H 为 2 或 3。4 表示补读了切换记录且已覆盖两条输入。
Refresh(i, h) ==
    /\ IF task = "scheduled" THEN h = 4 ELSE h \in {2, 3}
    /\ horizon' = IF h > horizon THEN h ELSE horizon
    /\ lease' = [lease EXCEPT ![i] = h]
    /\ UNCHANGED <<prepared, task, cut, misses, hits>>

Disconnect(i) ==
    /\ lease' = [lease EXCEPT ![i] = 0]
    /\ prepared' = prepared \ {i}
    /\ UNCHANGED <<task, horizon, cut, misses, hits>>

\* 目录切换早于输入时刻。保留旧副本，允许相同事件任意重投。
Select(i, t) ==
    /\ task = "scheduled"
    /\ t < lease[i] \/ (Fault = "inclusive" /\ t = lease[i])
    /\ IF lease[i] = 4 /\ t >= cut
       THEN /\ hits' = hits \cup {t} /\ UNCHANGED misses
       ELSE /\ misses' = misses \cup {t} /\ UNCHANGED hits
    /\ UNCHANGED <<prepared, task, horizon, cut, lease>>

Next ==
    \/ Publish \/ Cancel
    \/ \E i \in Replicas :
        \/ Prepare(i) \/ Disconnect(i)
        \/ \E h \in {2, 3, 4} : Refresh(i, h)
        \/ \E t \in Events : Select(i, t)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ prepared \subseteq Replicas /\ task \in {"preparing", "scheduled", "canceled"}
    /\ lease \in [Replicas -> 0..4] /\ horizon \in 0..4 /\ cut \in 0..3
    /\ hits \subseteq Events /\ misses \subseteq Events
SelectionMatchesInterval ==
    /\ \A t \in hits : t >= cut
    /\ \A t \in misses : t < cut
=============================================================================
