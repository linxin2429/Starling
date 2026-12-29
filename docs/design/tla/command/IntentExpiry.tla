----------------------------- MODULE IntentExpiry -----------------------------
\* ADR-0076，scheduler §5.3，services/scheduler/internal/biz/{register,cleanup}.go。
\* 一个意图可反复到达，同一请求可在等待锁的过程中跨过准入边界。时钟用相对 UUIDv7
\* 时间的小时数表示。占位与定时器在一个事务中提交，失败回滚不留痕；省略实际 SQL 与批量锁。
\* 不能重复生效、接受过期意图或删除仍需保留的回执。时间越过所有期限且清理持续成功时最终释放。
EXTENDS Integers
CONSTANT Fault
VARIABLES hour, start, first, copies, receipt, stale
vars == <<hour, start, first, copies, receipt, stale>>

Init ==
    /\ hour = -2 /\ start = -3 /\ first = -3
    /\ copies = 0 /\ receipt = FALSE /\ stale = FALSE

Tick ==
    /\ hour < 49 /\ hour' = hour + 1
    /\ UNCHANGED <<start, first, copies, receipt, stale>>
Begin ==
    /\ start = -3 /\ start' = hour
    /\ UNCHANGED <<hour, first, copies, receipt, stale>>
Rollback ==
    /\ start # -3 /\ start' = -3
    /\ UNCHANGED <<hour, first, copies, receipt, stale>>
Commit ==
    /\ start # -3 /\ copies < 2
    /\ LET decision == IF Fault = "arrival" THEN start ELSE hour
           valid == decision >= -1 /\ (decision < 25 \/ Fault = "replay")
           apply == valid /\ ~receipt
       IN /\ copies' = IF apply THEN copies + 1 ELSE copies
          /\ first' = IF apply /\ copies = 0 THEN hour ELSE first
          /\ receipt' = (receipt \/ apply)
          /\ stale' = (stale \/ (valid /\ hour \notin (-1)..24))
    /\ start' = -3
    /\ UNCHANGED hour
Sweep ==
    /\ receipt /\ Fault # "stuck"
    /\ (hour >= 25 \/ Fault = "early")
    /\ (hour >= first + 24 \/ Fault = "short")
    /\ receipt' = FALSE
    /\ UNCHANGED <<hour, start, first, copies, stale>>

Next == Tick \/ Begin \/ Rollback \/ Commit \/ Sweep
Spec == Init /\ [][Next]_vars /\ WF_vars(Sweep)
AtMostOnce == copies <= 1
Fresh == ~stale
Retained == (copies > 0 /\ hour < first + 24) => receipt
Purged == (<> (hour = 49)) => (<>[] ~receipt)
=============================================================================
