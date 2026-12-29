---------------------------- MODULE TaskSettlement ----------------------------
\* device.md §6.8、§6.9、§7.2，ADR-0036。pkg/lro/{runner,store,cleaner}.go。
\* 一项任务、两个执行者，省略文件字节、分片上传和推送。提交点是行锁内的事务，
\* 重复的 Prepare 不代表重复的 Apply。目标：每步至多提交一次，取消后停止普通写入，
\* 终态钩子只释放一次；若持续完成相隔一个超时窗口的扫描，失联任务最终也结束。
EXTENDS Naturals, Sequences

CONSTANTS RecheckStep, HonorCancel, IncludeStuck
Workers == {1, 2}
Idle == 3
VARIABLES importing, step, pending, cancel, outcome, writes,
          prepared, released, scan, last
vars == <<importing, step, pending, cancel, outcome, writes,
          prepared, released, scan, last>>

Init ==
    /\ importing \in BOOLEAN
    /\ step = 0 /\ pending = "none" /\ cancel = FALSE
    /\ outcome = "none" /\ writes = <<>>
    /\ prepared = [w \in Workers |-> Idle]
    /\ released = 0 /\ scan = FALSE /\ last = Idle

Active == outcome = "none"
End(to) ==
    /\ outcome' = to /\ pending' = "none"
    /\ released' = released + 1
    /\ UNCHANGED step

Finish(to) ==
    IF importing
      THEN /\ pending' = to /\ step' = 2
           /\ UNCHANGED <<released, outcome>>
      ELSE End(to)

\* 0 是排队中的首步消息，1 是下一普通步骤，2 是收尾。旧消息随时可重投。
Receive(w, m) ==
    /\ prepared[w] = Idle
    /\ prepared' = [prepared EXCEPT ![w] = IF Active /\ m = step THEN m ELSE Idle]
    /\ UNCHANGED <<step, pending, cancel, outcome, writes, released, scan, last>>

Cancel ==
    /\ Active /\ pending = "none" /\ ~cancel
    /\ cancel' = TRUE
    /\ IF step = 0 THEN End("canceled") ELSE UNCHANGED <<step, pending, released, outcome>>
    /\ UNCHANGED <<writes, prepared, scan, last>>

Ordinary(m) ==
    /\ writes' = Append(writes, <<m, cancel>>)
    /\ IF m = 0
         THEN /\ step' = 1
              /\ UNCHANGED <<pending, outcome, released>>
         ELSE Finish("succeeded") \/ Finish("failed")

Commit(w) ==
    LET m == prepared[w] IN
    /\ m # Idle /\ Active
    /\ ~RecheckStep \/ step = m
    /\ prepared' = [prepared EXCEPT ![w] = Idle]
    /\ UNCHANGED <<cancel, scan, last>>
    /\ IF m = 2 THEN End(pending) /\ UNCHANGED writes
       ELSE IF cancel /\ HonorCancel THEN Finish("canceled") /\ UNCHANGED writes
       ELSE Ordinary(m)

\* 永久错误或最后一次投递失败也在锁内核对步骤，不经过收尾。副本退出仅清空准备结果。
Fail(w) ==
    /\ prepared[w] # Idle
    /\ prepared' = [prepared EXCEPT ![w] = Idle]
    /\ UNCHANGED <<cancel, writes, scan, last>>
    /\ \/ UNCHANGED <<step, pending, released, outcome>>
       \/ Active /\ prepared[w] = step /\ End("failed")

\* 两次抽样间隔超过 stuck_after。两次读到同一活动步骤才将其按超时失败处理。
Sweep ==
    /\ scan' = ~scan /\ last' = step
    /\ IF Active /\ step = last /\ (IncludeStuck \/ pending = "none")
         THEN End("failed") ELSE UNCHANGED <<step, pending, released, outcome>>
    /\ UNCHANGED <<cancel, writes, prepared>>

Next ==
    /\ UNCHANGED importing
    /\ \/ Cancel \/ Sweep
       \/ \E w \in Workers : Commit(w) \/ Fail(w) \/ (\E m \in 0..step : Receive(w, m))
Spec == Init /\ [][Next]_vars

CommittedOnce ==
    /\ released = (IF Active THEN 0 ELSE 1)
    /\ \A i \in DOMAIN writes : writes[i][1] + 1 = i
CancelStopsWrites == \A i \in DOMAIN writes : ~writes[i][2]
EventuallySettled == ([]<>scan /\ []<>(~scan)) => <> (~Active)
=============================================================================
