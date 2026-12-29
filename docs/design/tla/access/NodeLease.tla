----------------------------- MODULE NodeLease -----------------------------
\* connector §5、§6.9–6.10、§6.13、§7.3、§8.2、§13。实现见
\* services/connector/internal/data/registry/lua/{renew,tombstone,claim}.lua
\* 与 services/connector/internal/biz/{session/link,reaper/batch}.go。
\* 单节点、单回收者、一次登记。观察已开始，续约失败不改变状态。
\* 区分本地租约检查和登记远端生效，不展开分批、真实时间及消息发送。
CONSTANTS RecheckLease, RejectTombstone
VARIABLES phase, key, candidate, reaped, written, overwritten, request, indexed
vars == <<phase, key, candidate, reaped, written, overwritten, request, indexed>>

Init ==
    /\ phase = "serving" /\ key = "live"
    /\ candidate = FALSE /\ reaped = FALSE /\ written = FALSE
    /\ overwritten = FALSE
    /\ request = "idle" /\ indexed = FALSE

Expire ==
    /\ key = "live"
    /\ key' = "missing"
    /\ phase' = IF phase = "serving" THEN "stale" ELSE phase
    /\ UNCHANGED <<candidate, reaped, written, overwritten, request, indexed>>

\* 回收者观察、判定和写墓碑之间，进程可以恢复续约。
Observe ==
    /\ key = "missing" /\ ~candidate /\ ~reaped
    /\ candidate' = TRUE
    /\ UNCHANGED <<phase, key, reaped, written, overwritten, request, indexed>>

Reap ==
    /\ candidate
    /\ LET proceed == ~RecheckLease \/ key = "missing"
       IN /\ key' = IF proceed THEN "tomb" ELSE key
          /\ overwritten' = (proceed /\ key = "live")
    /\ candidate' = FALSE
    /\ UNCHANGED <<phase, written, reaped, request, indexed>>

\* 只有一个成员，未登记时查不到条目，已登记时经离线确认后清理。
\* 两种情况均会清空该节点的索引。此处只观察清理完成后的写入。
Sweep ==
    /\ key = "tomb" /\ ~reaped
    /\ reaped' = TRUE /\ indexed' = FALSE
    /\ UNCHANGED <<phase, key, candidate, written, overwritten, request>>

ExpireTomb ==
    /\ key = "tomb" /\ reaped
    /\ key' = "missing"
    /\ UNCHANGED <<phase, candidate, reaped, written, overwritten, request, indexed>>

Renew ==
    /\ phase \in {"serving", "stale", "draining"}
    /\ IF RejectTombstone /\ key = "tomb"
          THEN /\ phase' = "exited" /\ UNCHANGED key
          ELSE /\ phase' = IF phase = "draining" THEN phase ELSE "serving"
               /\ key' = "live"
    /\ UNCHANGED <<candidate, reaped, written, overwritten, request, indexed>>

Index ==
    /\ phase = "serving" /\ request = "idle"
    /\ indexed' = TRUE /\ request' = "indexed"
    /\ UNCHANGED <<phase, key, candidate, reaped, written, overwritten>>

SendClaim ==
    /\ phase = "serving" /\ request = "indexed"
    /\ request' = "inflight"
    /\ UNCHANGED <<phase, key, candidate, reaped, written, overwritten, indexed>>

\* Claim 发送后由设备所在分片执行，不再读取节点租约和节点索引。
ApplyClaim ==
    /\ request = "inflight"
    /\ request' = "applied"
    /\ written' = reaped
    /\ UNCHANGED <<phase, key, candidate, reaped, overwritten, indexed>>

Drain ==
    /\ phase \in {"serving", "stale"}
    /\ phase' = "draining"
    /\ UNCHANGED <<key, candidate, reaped, written, overwritten, request, indexed>>

Exit ==
    /\ phase # "exited"
    /\ phase' = "exited"
    /\ UNCHANGED <<key, candidate, reaped, written, overwritten, request, indexed>>

Next == Expire \/ Observe \/ Reap \/ Sweep \/ Renew \/ Index \/ SendClaim \/ ApplyClaim
        \/ Drain \/ Exit \/ ExpireTomb
Spec == Init /\ [][Next]_vars
BeforeExpiry == Init /\ [][Next /\ ~ExpireTomb]_vars

\* 单独复核无在途请求的条件保证和墓碑过期反例。Spec 与 BeforeExpiry
\* 均允许在途登记跨越回收，后者以 inflight 配置重放现行设计反例。
QuietSweep == Next /\ (Sweep => request \notin {"indexed", "inflight"})
CleanWindow == Init /\ [][QuietSweep /\ ~ExpireTomb]_vars
ExpiryOnly == Init /\ [][QuietSweep]_vars

\* 已回收的旧实例不再登记会话。记录历史事实，不能随键过期清零。
NoReturnAfterReap == ~written
RenewalWins == ~overwritten
=============================================================================
