------------------------------ MODULE Reader ------------------------------
\* telemetry-log §4.3、§4.4，标准化日志的读者位置、单条转存、接管与裁剪。
\* 三帧、容量两帧。一个读者有两个副本，可同时认为自己拥有分区。多个读者的加入和退出见 Roster。
\* 第 2 帧含有一条可能写入失败的记录。位置、归属版本和未决在读者的数据库中同事务更新，
\* mirror 是写到 KV 供裁剪使用的副本。省略批次大小、存储内部的幂等写和数据库自身的故障。
EXTENDS Naturals
CONSTANTS Early, Cas, Joint, Open, Stay, Confirm, Age, Finish, Endless, Note
VARIABLES tail, first, pos, rev, rep, sink, gap, retry, row, mirror, target, steals, lost, tries
vars == <<tail, first, pos, rev, rep, sink, gap, retry, row, mirror, target, steals, lost, tries>>
db == <<pos, rev, row>>
bus == <<tail, first, mirror, target>>
N == 3
Reps == {1,2}
Idle == [on |-> FALSE, pos |-> 0, rev |-> 0, div |-> FALSE]
Init ==
    /\ tail = 0 /\ first = 1 /\ pos = 0 /\ rev = 0 /\ rep = [r \in Reps |-> Idle]
    /\ sink = {} /\ gap = {} /\ retry = FALSE /\ row = "none" /\ mirror = 0
    /\ target = 0 /\ steals = 0 /\ lost = FALSE /\ tries = 0
\* 容量用完时拒绝新帧，背压传回处理器。
Write ==
    /\ tail < N /\ tail-first+1 < 2 /\ tail' = tail+1
    /\ UNCHANGED <<first, mirror, target, db, rep, sink, gap, retry, steals, lost, tries>>
\* 认领使归属版本加一。旧副本仍在运行时也可能发生，与进程退出合计两次。
Claim(r) ==
    /\ ~rep[r].on /\ ((\A q \in Reps : ~rep[q].on) \/ steals < 2)
    /\ steals' = IF \E q \in Reps : rep[q].on THEN steals+1 ELSE steals
    /\ rev' = rev+1 /\ rep' = [rep EXCEPT ![r] = [on |-> TRUE, pos |-> pos, rev |-> rev+1, div |-> FALSE]]
    /\ UNCHANGED <<pos, row, bus, sink, gap, retry, lost, tries>>
Crash(r) ==
    /\ rep[r].on /\ steals < 2 /\ steals' = steals+1 /\ rep' = [rep EXCEPT ![r] = Idle]
    /\ UNCHANGED <<db, bus, sink, gap, retry, lost, tries>>
Up(r) == rep[r].pos+1
Can(r) == rep[r].on /\ Up(r) <= tail /\ Up(r) >= first
Handle(r) ==
    /\ Can(r) /\ sink' = sink \cup {Up(r)} /\ rep' = [rep EXCEPT ![r].pos = @+1]
    /\ UNCHANGED <<db, bus, gap, retry, steals, lost, tries>>
\* 单条失败先写入重试流，编号固定，重复写入由流去重，未决留到提交位置时一起登记。
\* 破坏配置先单独登记未决，之后可能改为直接写成功，或在转存前退出。
MarkFirst(r) ==
    /\ ~Joint /\ Can(r) /\ Up(r) = 2 /\ row = "none" /\ row' = "open"
    /\ UNCHANGED <<pos, rev, rep, bus, sink, gap, retry, steals, lost, tries>>
Divert(r) ==
    /\ Can(r) /\ Up(r) = 2 /\ (Joint \/ row # "none") /\ retry' = TRUE
    /\ rep' = [rep EXCEPT ![r].pos = @+1, ![r].div = TRUE]
    /\ UNCHANGED <<db, bus, sink, gap, steals, lost, tries>>
\* 未决达到上限，或确定重试也无法写入时不再转存。先写死信和缺口，再推进位置。
Discard(r) ==
    /\ Can(r) /\ Up(r) = 2 /\ gap' = IF Note THEN gap \cup {2} ELSE gap
    /\ rep' = [rep EXCEPT ![r].pos = @+1]
    /\ UNCHANGED <<db, bus, sink, retry, steals, lost, tries>>
\* 要读的帧已被裁剪。先确认自己仍持有分区，再判断是否真的丢失。
Missing(r) ==
    /\ rep[r].on /\ Up(r) < first
    /\ IF Confirm /\ rev # rep[r].rev THEN rep' = [rep EXCEPT ![r] = Idle] /\ UNCHANGED lost
       ELSE lost' = TRUE /\ UNCHANGED rep
    /\ UNCHANGED <<db, bus, sink, gap, retry, steals, tries>>
\* 重试得到结论：补写成功，或进入死信并登记缺口。先到的结论留下标记，之后的登记不再打开它。
Resolve ==
    /\ retry /\ (Endless \/ tries < 2) /\ retry' = FALSE
    /\ \/ sink' = sink \cup {2} /\ UNCHANGED gap
       \/ gap' = gap \cup {2} /\ UNCHANGED sink
    /\ row' = IF Stay THEN "done" ELSE "none"
    /\ UNCHANGED <<pos, rev, rep, bus, steals, lost, tries>>
\* 重试处理中途退出，消息会再次投递。破坏配置让服务端限制投递次数，耗尽后消息留在流中，不再有人处理。
Abort == /\ retry /\ tries < 2 /\ tries' = tries+1
         /\ UNCHANGED <<db, bus, rep, sink, gap, retry, steals, lost>>
Commit(r) ==
    /\ rep[r].on /\ (rep[r].pos # pos \/ (Early /\ Can(r)))
    /\ IF Cas /\ rev # rep[r].rev
       THEN rep' = [rep EXCEPT ![r] = Idle] /\ UNCHANGED db
       ELSE /\ pos' = IF Early /\ Can(r) THEN Up(r) ELSE rep[r].pos
            /\ rep' = [rep EXCEPT ![r].div = FALSE] /\ UNCHANGED rev
            /\ row' = IF Joint /\ Open /\ rep[r].div /\ row = "none" THEN "open" ELSE row
    /\ UNCHANGED <<bus, sink, gap, retry, steals, lost, tries>>
Copy ==
    /\ mirror < pos /\ mirror' = pos
    /\ UNCHANGED <<tail, first, target, db, rep, sink, gap, retry, steals, lost, tries>>
\* 裁剪先算目标再清理，两步之间可以插入任何动作。
Plan ==
    /\ LET low == IF Age THEN tail ELSE mirror IN
       target = 0 /\ low >= first /\ target' = low
    /\ UNCHANGED <<tail, first, mirror, db, rep, sink, gap, retry, steals, lost, tries>>
Purge ==
    /\ target >= first /\ first' = target+1 /\ target' = 0
    /\ UNCHANGED <<tail, mirror, db, rep, sink, gap, retry, steals, lost, tries>>
Next == Write \/ Resolve \/ Abort \/ Copy \/ Plan \/ Purge
        \/ \E r \in Reps : Claim(r) \/ Crash(r) \/ Handle(r) \/ MarkFirst(r) \/ Divert(r) \/ Discard(r) \/ Missing(r) \/ Commit(r)
Spec == Init /\ [][Next]_vars /\ WF_vars(Write) /\ WF_vars(Resolve) /\ WF_vars(Finish /\ Copy)
        /\ WF_vars(Plan) /\ WF_vars(Purge)
        /\ \A r \in Reps : WF_vars(Claim(r)) /\ WF_vars(Handle(r)) /\ WF_vars(Missing(r)) /\ WF_vars(Commit(r))
\* 还没有读过的帧不会被裁剪，位置也不会退到已裁剪的范围。
Retained == first <= pos+1
\* 位置以内的每一帧都已写入、登记缺口，或者已在重试流中。
Truthful == 1..pos \subseteq sink \cup gap \cup (IF retry THEN {2} ELSE {})
\* 窗口使用的结论：位置以内没有未决的帧已写入或登记缺口。
Covered == (1..pos) \ (IF row = "open" THEN {2} ELSE {}) \subseteq sink \cup gap
\* 没有丢失数据时不会登记假缺口。
Honest == ~lost
\* 未决最终关闭，否则窗口永久不能就绪。
Cleared == (row = "open") ~> (row # "open")
\* 全部帧最终写入或登记缺口。Finish 为假时位置副本停止更新，日志写满后不再前进。
Drained == <>(sink \cup gap = 1..N)
=============================================================================
