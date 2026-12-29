----------------------------- MODULE SessionFamily -----------------------------
\* iam.md §6.2、§6.3、§7.1～7.3，ADR-0026。services/iam/internal/biz/auth_refresh.go。
\* 一个已登录用户，一个会话，两个页签。省略登录前置、凭据内容、时钟偏差和下游传播。
\* 目标：同一代只轮换一次，租户重新启用不能恢复旧会话，超宽限期的请求须提交吊销证据。
EXTENDS Naturals

CONSTANTS KeepCutoff, Reissue, WriteEvent
Clients == {"a", "b"}
Idle == 3
VARIABLES tenant, cutoff, user, session, gen, grace, pending,
          issued, retired, replayLog, outbox
vars == <<tenant, cutoff, user, session, gen, grace, pending,
          issued, retired, replayLog, outbox>>

Init ==
    /\ tenant = "active" /\ cutoff = FALSE
    /\ user = "active" /\ session = "active"
    /\ gen = 0 /\ grace = FALSE
    /\ pending = [i \in Clients |-> Idle]
    /\ issued = {}
    /\ retired = FALSE /\ replayLog = FALSE /\ outbox = FALSE

\* 任一已产生的代数可在事务外完成预检，竞争另一页签或管理操作的事务。
Prepare(i) ==
    /\ pending[i] = Idle
    /\ \E g \in 0..gen : pending' = [pending EXCEPT ![i] = g]
    /\ UNCHANGED <<tenant, cutoff, user, session, gen, grace,
                   issued, retired, replayLog, outbox>>

NoWrite == UNCHANGED <<session, gen, grace, issued, replayLog, outbox>>
Drop(i) ==
    /\ pending' = [pending EXCEPT ![i] = Idle]
    /\ UNCHANGED <<tenant, cutoff, user, retired>>

\* 记录提交时的请求代、响应代与历史停用事实，区别于延迟送达客户端的时间。
Issue(g) ==
    /\ gen' = IF g = gen \/ ~Reissue THEN gen + 1 ELSE gen
    /\ gen' <= 2
    /\ grace' = TRUE
    /\ issued' = issued \cup {<<g, gen', retired>>}
    /\ UNCHANGED <<session, replayLog, outbox>>

Reuse ==
    /\ session' = "revoked"
    /\ replayLog' = TRUE
    /\ outbox' = WriteEvent
    /\ UNCHANGED <<gen, grace, issued>>

Commit(i) ==
    LET g == pending[i] IN
    /\ g # Idle
    /\ Drop(i)
    /\ IF session # "active" THEN NoWrite
       ELSE IF g + 1 < gen \/ (g + 1 = gen /\ ~grace) THEN Reuse
       ELSE IF tenant # "active" \/ cutoff \/ user # "active" THEN NoWrite
       ELSE Issue(g)

TenantChange ==
    /\ tenant' = IF tenant = "active" THEN "disabled" ELSE "active"
    /\ cutoff' = (tenant' = "disabled" \/ KeepCutoff)
    /\ retired' = TRUE
    /\ NoWrite
    /\ UNCHANGED <<user, pending>>

UserChange ==
    /\ user # "deleted"
    /\ user' \in {"active", "disabled", "deleted"} \ {user}
    /\ session' = IF session = "active" /\ user' # "active" THEN "revoked" ELSE session
    /\ outbox' = (outbox \/ (session = "active" /\ user' # "active"))
    /\ UNCHANGED <<tenant, cutoff, gen, grace, pending, issued, retired, replayLog>>

EndSession ==
    /\ session = "active"
    /\ session' \in {"expired", "revoked"}
    /\ outbox' = (session' = "revoked")
    /\ UNCHANGED <<tenant, cutoff, user, gen, grace, pending, issued, retired, replayLog>>

EndGrace ==
    /\ grace /\ grace' = FALSE
    /\ UNCHANGED <<tenant, cutoff, user, session, gen, pending,
                   issued, retired, replayLog, outbox>>

\* 提交前退出丢失本地请求。提交后响应丢失不改库，重试可再次选择同一代。
Next ==
    \/ TenantChange \/ UserChange \/ EndSession \/ EndGrace
    \/ \E i \in Clients : Prepare(i) \/ Commit(i) \/ (Drop(i) /\ NoWrite)
Spec == Init /\ [][Next]_vars

OneSuccessor == \A r \in issued : r[2] = r[1] + 1
NoRenewalAfterDisable == \A r \in issued : ~r[3]
DurableRevocation == replayLog => (session = "revoked" /\ outbox)
=============================================================================
