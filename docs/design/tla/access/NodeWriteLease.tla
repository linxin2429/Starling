-------------------------- MODULE NodeWriteLease --------------------------
\* connector §6.10 修订，data-plane §5.3。待修改的现行实现位于
\* services/connector/internal/data/registry/{lease,session}.go 和 lua/。
\* 首次租约和节点索引已确认。单节点、一个回收者和一项登记，
\* SADD 代表索引写，Claim 也代表对账补写。省略分批、复制过程和早退删键。
EXTENDS Naturals
CONSTANT Fault
VARIABLES now, issued, known, reply, tomb, swept, ready, step, stamp, indexed, written
vars == <<now, issued, known, reply, tomb, swept, ready, step, stamp, indexed, written>>

\* 时间只保留先后关系。签发后两步到期，三步后不能续约，立碑后四步失效。
\* 分片最多慢一步。更快的时钟只能拒绝更多写入。
TTL == 2
MaxAge == 3
Retention == 4
Init ==
    /\ now = 1 /\ issued = 1 /\ known = 1 /\ reply = 0
    /\ tomb = 0 /\ swept = FALSE /\ ready = TRUE
    /\ step = "idle" /\ stamp = 0 /\ indexed = FALSE /\ written = FALSE

Tick ==
    /\ now < 8 /\ now' = now + 1
    /\ UNCHANGED <<issued, known, reply, tomb, swept, ready, step, stamp, indexed, written>>

\* 续约请求可任意晚才执行。成功但应答丢失时，下一次沿用旧的签发时间。
\* tomb 保留立碑历史。lost 表示续约时因提前丢写而看不到墓碑。
\* 拒绝或未生效可停顿。进程退出后在途写仍可落到其他分片。
Renew ==
    /\ known > 0 /\ reply = 0
    /\ now >= tomb \/ Fault = "lost"
    /\ Fault \in {"age", "legacy"} \/ now < known + MaxAge
    /\ issued' = now
    /\ reply' \in {0, now}
    /\ UNCHANGED <<now, known, tomb, swept, ready, step, stamp, indexed, written>>

\* 若允许首次请求超时后以同一 ID 重发，重发可以先成功。原命令仍可能
\* 在键再次消失后按首次创建执行，绕过上次签发时间检查。
DelayedCreate ==
    /\ Fault = "startup" /\ now >= tomb /\ now >= issued + TTL
    /\ issued' = now
    /\ UNCHANGED <<now, known, reply, tomb, swept, ready, step, stamp, indexed, written>>

Receive ==
    /\ reply > 0 /\ known' = reply /\ reply' = 0
    /\ UNCHANGED <<now, issued, tomb, swept, ready, step, stamp, indexed, written>>

Exit ==
    /\ known > 0 /\ known' = 0 /\ reply' = 0
    /\ UNCHANGED <<now, issued, tomb, swept, ready, step, stamp, indexed, written>>

\* 抢先续约的交错另见 NodeLease。这里仍按租约所在分片的到期状态复核。
Reap ==
    /\ tomb = 0 /\ now >= issued + TTL
    /\ tomb' = now + Retention
    /\ UNCHANGED <<now, issued, known, reply, swept, ready, step, stamp, indexed, written>>

\* 领导权、扫描、离线确认和删除所需的依赖可反复中断。
Availability ==
    /\ ready' = ~ready
    /\ UNCHANGED <<now, issued, known, reply, tomb, swept, step, stamp, indexed, written>>

Sweep ==
    /\ ready /\ tomb > 0 /\ ~swept
    /\ Fault # "forget" \/ now < tomb
    /\ swept' = TRUE /\ indexed' = FALSE
    /\ UNCHANGED <<now, issued, known, reply, tomb, ready, step, stamp, written>>

\* 正向配置允许本地时钟停住，仍须在目标分片挡住。反例只在租约有效时发送。
Send ==
    /\ known > 0 /\ step \in {"idle", "confirmed"}
    /\ Fault = "none" \/ now < known + TTL
    /\ step' = IF step = "idle" THEN "index" ELSE "claim"
    /\ stamp' = known
    /\ UNCHANGED <<now, issued, known, reply, tomb, swept, ready, indexed, written>>

Allowed(lag) ==
    \/ Fault \in {step, "legacy"}
    \/ now + 1 < stamp + TTL + lag

Apply(lag) ==
    /\ step \in {"index", "claim"}
    /\ LET ok == Allowed(lag)
       IN /\ indexed' = (indexed \/ (step = "index" /\ ok))
          /\ written' = (step = "claim" /\ ok /\ swept)
          /\ step' = CASE ok /\ now >= stamp + TTL -> "late"
                        [] ok /\ step = "index" -> "confirmed"
                        [] OTHER -> IF ok THEN "applied" ELSE "denied"
    /\ UNCHANGED <<now, issued, known, reply, tomb, swept, ready, stamp>>

Next ==
    \/ Tick \/ Renew \/ DelayedCreate \/ Receive \/ Exit \/ Reap \/ Availability \/ Sweep \/ Send
    \/ \E lag \in 0..(IF Fault = "clock" THEN 2 ELSE 1) : Apply(lag)
Spec == Init /\ [][Next]_vars /\ WF_vars(Sweep)

NoReturnAfterReap == ~written
WithinGrant == step # "late"
NoLateIndex == swept => ~indexed
NoNewLease == tomb > 0 => now >= issued + TTL
FinishReap == (<>[]ready) => ((tomb > 0) ~> swept)
=============================================================================
