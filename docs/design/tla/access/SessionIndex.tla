-------------------------- MODULE SessionIndex --------------------------
\* connector §5、§6.8–6.10，data-plane §5.3，ADR-0072 提议。
\* services/connector/internal/biz/session/{lifecycle,reconcile}.go 和
\* internal/data/registry/session.go。一个节点、同一设备两次连接、一个回收者。
\* A 的 SREM 或 claim 已发出，B 可重连。条目只区分归属，不展开 epoch、
\* 消息确认和多个 slot 的时钟。截止与立碑的关系另由 NodeWriteLease 检查。
CONSTANT Fault
VARIABLES op, pending, phase, expired, indexed, entry, second, swept, up
vars == <<op, pending, phase, expired, indexed, entry, second, swept, up>>

Init ==
    /\ op \in {"remove", "claim"} /\ pending = TRUE /\ phase = "waiting"
    /\ expired = FALSE /\ indexed = TRUE /\ entry = "none"
    /\ second = "idle" /\ swept = FALSE /\ up = TRUE

\* A 已经 SADD 正在登记，或已按 epoch 删除旧条目正在移除索引。
WriteA ==
    /\ indexed' = IF op = "remove" THEN FALSE ELSE indexed
    /\ entry' = IF op = "claim" THEN "A" ELSE entry

ApplyA ==
    /\ pending /\ pending' = FALSE
    \* remove 配置指定 B 登记成功后旧 SREM 才落地。默认配置也可在两步间执行。
    /\ Fault # "remove" \/ op # "remove" \/ second = "accepted"
    /\ IF ~expired \/ Fault = "deadline" THEN WriteA ELSE UNCHANGED <<indexed, entry>>
    /\ UNCHANGED <<op, phase, expired, second, swept, up>>

\* 脚本执行前后均可超时。成功应答必须对应唯一尝试。
Result ==
    /\ phase = "waiting"
    /\ \/ /\ ~pending /\ phase' = "free"
       \/ phase' = IF Fault = op THEN "free" ELSE "unknown"
    /\ UNCHANGED <<op, pending, expired, indexed, entry, second, swept, up>>

\* 网络层重发先成功，原 SREM 未结束。
RetryAck ==
    /\ Fault = "retry" /\ op = "remove" /\ pending /\ ~expired /\ phase = "waiting"
    /\ WriteA /\ phase' = "free"
    /\ UNCHANGED <<op, pending, expired, second, swept, up>>

\* 旧命令的 E 不因节点续约而延后。活节点随后仍可用新租约写入。
Expire ==
    /\ ~expired /\ expired' = TRUE
    /\ UNCHANGED <<op, pending, phase, indexed, entry, second, swept, up>>

\* 同一 ClientId 暂停新写。取得旧截止已过的证据并核对后才可放行。
\* 无本地连接的 A 若已登记，先确认下线并清理。核对失败时保留未知状态。
Resolve ==
    /\ phase = "unknown" /\ up /\ expired /\ Fault # "stuck"
    /\ phase' = "free" /\ entry' = "none" /\ indexed' = FALSE
    /\ UNCHANGED <<op, pending, expired, second, swept, up>>

\* 迟到的业务清理重入本地锁，复核当前所有者。B 的两步之间仍持锁。
RepeatRelease ==
    /\ phase = "free" /\ op = "remove" /\ second # "adding" /\ indexed
    /\ entry # "B" \/ Fault = "blind"
    /\ indexed' = FALSE
    /\ UNCHANGED <<op, pending, phase, expired, entry, second, swept, up>>

AddB ==
    /\ phase = "free" /\ second = "idle"
    /\ indexed' = TRUE /\ second' = "adding"
    /\ UNCHANGED <<op, pending, phase, expired, entry, swept, up>>

ClaimB ==
    /\ phase = "free" /\ second = "adding"
    /\ entry' = "B" /\ second' = "accepted"
    /\ UNCHANGED <<op, pending, phase, expired, indexed, swept, up>>

\* B 已正常下线，后续没有第三次登记。
CloseB ==
    /\ phase = "free" /\ second = "accepted" /\ entry = "B"
    /\ entry' = "none" /\ indexed' = FALSE /\ second' = "closed"
    /\ UNCHANGED <<op, pending, phase, expired, swept, up>>

Exit ==
    /\ phase # "gone" /\ phase' = "gone"
    /\ UNCHANGED <<op, pending, expired, indexed, entry, second, swept, up>>

\* 等全部租约到期并立碑后回收。查无成员时，回收者确实找不到对应条目。
Sweep ==
    /\ phase = "gone" /\ expired /\ ~swept /\ up
    /\ entry' = IF indexed THEN "none" ELSE entry
    /\ swept' = TRUE /\ indexed' = FALSE
    /\ UNCHANGED <<op, pending, phase, expired, second, up>>

Availability ==
    /\ up' = ~up
    /\ UNCHANGED <<op, pending, phase, expired, indexed, entry, second, swept>>

Next == ApplyA \/ Result \/ RetryAck \/ Expire \/ Resolve \/ RepeatRelease
        \/ AddB \/ ClaimB \/ CloseB \/ Exit \/ Sweep \/ Availability
Spec == Init /\ [][Next]_vars /\ WF_vars(Resolve) /\ WF_vars(Sweep)

Reachable == entry # "none" => indexed
LatestOwner == second = "accepted" => entry # "A"
ClosedStaysClosed == second = "closed" => entry = "none"
NoResidue == swept => (~indexed /\ entry = "none")
Settled == (<>[]up) => ((phase = "unknown" /\ expired) ~> (phase = "free" \/ swept))
=============================================================================
