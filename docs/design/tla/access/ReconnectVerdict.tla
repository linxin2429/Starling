-------------------------- MODULE ReconnectVerdict --------------------------
\* processor §6.7，data-plane §5.2、§5.3。实现见
\* services/processor/internal/biz/status.go 的 expire。
\* 一台设备的第一代会话已断开并等待防抖判定，第二代在另一节点登记。
\* 登记可以晚于该节点的回收生效，留下没有索引的条目。
\* 上线时刻均在防抖期内，计划时刻的判定见 command/OfflineDebounce。
\* 省略定时器重投、设备再次断开和回收者补发的重复事件。只有已宕机的节点会被回收，
\* 没有模拟仍在运行的节点被回收后断开设备的过程。
EXTENDS Naturals
CONSTANT Fault
VARIABLES node, lease, reaped, claim, entry, conn, seen, judged, pending, status
vars == <<node, lease, reaped, claim, entry, conn, seen, judged, pending, status>>

\* 状态按 Online(1)、Offline(1)、Online(2)、Offline(2) 编号，编号大者为新。
Init ==
    /\ node = "up" /\ lease = TRUE /\ reaped = FALSE /\ claim = "none"
    /\ entry = FALSE /\ conn = FALSE /\ seen = "none" /\ judged = FALSE
    /\ pending = {} /\ status = 1

\* 登记发出后可以任意晚执行，节点退出或被回收都不能撤回它。
Send ==
    /\ node = "up" /\ lease /\ claim = "none" /\ claim' = "inflight"
    /\ UNCHANGED <<node, lease, reaped, entry, conn, seen, judged, pending, status>>

Apply ==
    /\ claim = "inflight" /\ claim' = "applied" /\ entry' = TRUE
    /\ UNCHANGED <<node, lease, reaped, conn, seen, judged, pending, status>>

Accept ==
    /\ node = "up" /\ claim = "applied" /\ ~conn
    /\ conn' = TRUE /\ pending' = pending \cup {3}
    /\ UNCHANGED <<node, lease, reaped, claim, entry, seen, judged, status>>

\* 宕机时会话不能由本节点发出离线。未被接受的登记视为设备已放弃。
Die ==
    /\ node = "up" /\ node' = "dead" /\ conn' = FALSE
    /\ UNCHANGED <<lease, reaped, claim, entry, seen, judged, pending, status>>

\* 健康节点的租约也可能短暂缺失，随后由续约恢复。
Expire ==
    /\ lease /\ lease' = FALSE
    /\ UNCHANGED <<node, reaped, claim, entry, conn, seen, judged, pending, status>>

Restore ==
    /\ node = "up" /\ ~lease /\ lease' = TRUE
    /\ UNCHANGED <<node, reaped, claim, entry, conn, seen, judged, pending, status>>

\* 回收只处理此刻查到的条目，清空索引后不再查看该节点。
Reap ==
    /\ node = "dead" /\ ~lease /\ ~reaped
    /\ reaped' = TRUE /\ entry' = FALSE
    /\ pending' = IF entry THEN pending \cup {4} ELSE pending
    /\ UNCHANGED <<node, lease, claim, conn, seen, judged, status>>

\* 先读会话，再读节点租约，两次读取之间其他动作都可以发生。
Look ==
    /\ seen = "none"
    /\ seen' = IF IF Fault = "order" THEN lease ELSE entry THEN "yes" ELSE "no"
    /\ UNCHANGED <<node, lease, reaped, claim, entry, conn, judged, pending, status>>

\* 会话或租约任一读取失败，都按未重连处理。
Judge(readable) ==
    /\ seen # "none" /\ ~judged /\ judged' = TRUE
    /\ LET second == CASE Fault = "order" -> entry [] Fault = "unchecked" -> TRUE [] OTHER -> lease
       IN pending' = IF readable /\ seen = "yes" /\ second THEN pending ELSE pending \cup {2}
    /\ UNCHANGED <<node, lease, reaped, claim, entry, conn, seen, status>>

\* 不同来源的事件可以按任意先后到达 device。
Deliver(s) ==
    /\ s \in pending /\ pending' = pending \ {s}
    /\ status' = IF s > status \/ Fault = "arrival" THEN s ELSE status
    /\ UNCHANGED <<node, lease, reaped, claim, entry, conn, seen, judged>>

Next ==
    \/ Send \/ Apply \/ Accept \/ Die \/ Expire \/ Restore \/ Reap \/ Look
    \/ \E readable \in BOOLEAN : Judge(readable)
    \/ \E s \in pending : Deliver(s)
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ node \in {"up", "dead"} /\ claim \in {"none", "inflight", "applied"}
    /\ {lease, reaped, entry, conn, judged} \subseteq BOOLEAN /\ seen \in {"none", "yes", "no"}
    /\ pending \subseteq 2..4 /\ status \in 1..4
Settled == judged /\ pending = {} /\ claim # "inflight"
\* 节点已宕机并回收，设备最终显示离线。
DeadGoesOffline == (Settled /\ reaped) => status \in {2, 4}
\* 连接仍在健康节点上，多发的旧离线不改变在线状态。
LiveStaysOnline == (Settled /\ conn) => status = 3
=============================================================================
