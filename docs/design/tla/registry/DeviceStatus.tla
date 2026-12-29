----------------------------- MODULE DeviceStatus -----------------------------
\* device.md §5.3、§6.6、§7.1。services/device/internal/{biz,data}/connectivity.go。
\* 一台设备，四种可反复到达的事件，按提交顺序串行观察。省略非法报文与批内计数。
\* 目标：连接状态取最大 (epoch, rank)，激活取最早时间，删除后迟到的事件不得复活连接。
EXTENDS Naturals, Sequences

CONSTANTS Ordered, Recheck

\* 事件编号同时表示 (epoch, rank) 的全序。旧会话的离线时间晚于新会话的上线。
Events == 1..4
At == <<1, 2, 4, 3>>
Status == <<"online", "sleep", "offline", "online">>

VARIABLES admin, conn, activation, delivered, pending, first
vars == <<admin, conn, activation, delivered, pending, first>>

Init ==
    /\ admin = "enabled"
    /\ conn = 0
    /\ activation = 5
    /\ delivered = {}
    /\ pending = {}
    /\ first = "none"

\* pending 记录在删设备之前已到达、尚未完成行锁复核的消息。重投可再次加入。
Receive(e) ==
    /\ admin # "deleted"
    /\ pending' = pending \cup {e}
    /\ UNCHANGED <<admin, conn, activation, delivered, first>>

Commit(e) ==
    /\ e \in pending
    /\ pending' = pending \ {e}
    /\ IF admin = "deleted" /\ Recheck
         THEN UNCHANGED <<conn, activation, delivered, first>>
         ELSE /\ conn' = IF Ordered /\ conn > e THEN conn ELSE e
              /\ activation' = IF At[e] < activation THEN At[e] ELSE activation
              /\ delivered' = delivered \cup {e}
              /\ first' = IF first = "none" /\ admin = "enabled"
                                /\ activation = 5 THEN Status[e] ELSE first
    /\ UNCHANGED admin

Manage ==
    /\ admin # "deleted"
    /\ admin' \in {"enabled", "disabled", "deleted"} \ {admin}
    /\ conn' = IF admin' = "deleted" THEN 0 ELSE conn
    /\ UNCHANGED <<activation, delivered, pending, first>>

\* 事务失败或副本退出只丢本地批次。提交后未确认可再次 Receive。
Crash ==
    /\ pending' = {}
    /\ UNCHANGED <<admin, conn, activation, delivered, first>>

Next == Manage \/ Crash \/ \E e \in Events : Receive(e) \/ Commit(e)
Spec == Init /\ [][Next]_vars

\* 独立对照：同一 epoch 的后续状态在本次上线提交后才能提交。仍允许乱序接收、
\* 跨 epoch 交错、相同事件重投以及删除后复核。两个 epoch 的起点分别为事件 1 和 4。
SessionStart == <<1, 1, 1, 4>>
AfterStart(e) ==
    /\ e = SessionStart[e] \/ SessionStart[e] \in delivered \/ admin = "deleted"
    /\ Commit(e)
StartFirstNext == Manage \/ Crash \/ \E e \in Events : Receive(e) \/ AfterStart(e)
StartFirstSpec == Init /\ [][StartFirstNext]_vars

Merged ==
    /\ (admin # "deleted" /\ delivered # {}) =>
          (conn \in delivered /\ \A e \in delivered : conn >= e)
    /\ (delivered # {}) =>
          (activation \in {At[e] : e \in delivered} /\
           \A e \in delivered : activation <= At[e])

NoResurrection == admin = "deleted" => conn = 0

\* §7.1 图中未激活设备接收首个状态事件的唯一去向。原规则可直接违反这条图示。
FirstEdgeInDiagram == first \in {"none", "online"}
=============================================================================
