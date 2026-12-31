------------------------------ MODULE Commit ------------------------------
\* telemetry-log §4.2、§4.4，处理器按来源次序写标准化日志，以及两级日志的裁剪。
\* 三条来源，前两条在同一个原始帧。两个处理器可以同时认为自己拥有分区。
\* 请求可丢失、迟到或丢失确认，进程可退出。两个处理器的配置快照不同，同一来源会算出不同结果。
\* 省略报文内容、压缩、名额和依赖熔断。读者位置见 Reader，此处假定读者可能已读完全部帧。
EXTENDS Naturals, Sequences
CONSTANTS Fence, Reread, Redo, Skip, Wait, After, Keep, Whole, Settle, Drain
VARIABLES out, w, net, side, mark, cutRaw, lost, faults
vars == <<out, w, net, side, mark, cutRaw, lost, faults>>
N == 3
Writers == {"a","b"}
Max(x,y) == IF x >= y THEN x ELSE y
Off == [st |-> "off", tail |-> 0, pos |-> 0, sent |-> {}, todo |-> {}, acted |-> 0]
End == IF out = <<>> THEN 0 ELSE out[Len(out)].to
Init ==
    /\ out = <<>> /\ w = [x \in Writers |-> Off] /\ net = {}
    /\ side = {} /\ mark = 0 /\ cutRaw = 0 /\ lost = FALSE /\ faults = 0
\* 接管时从标准化日志末帧取得位置。末帧已被裁剪时无法与新建的空流区分，只能从头开始。
Load(x) ==
    /\ w[x].st = "off"
    /\ LET last == IF out # <<>> /\ ~lost THEN out[Len(out)] ELSE [from |-> 1, to |-> 0] IN
       w' = [w EXCEPT ![x] = [st |-> "check", tail |-> Len(out), pos |-> last.to, sent |-> {}, acted |-> 0,
                             todo |-> IF Redo THEN last.from..last.to ELSE {}]]
    /\ UNCHANGED <<out, net, side, mark, cutRaw, lost, faults>>
\* 来源位置记录已越过末帧时，动作由上一个持有者完成，不再补做。末帧为空帧时没有动作，位置记录仍可能落后，须由接管者写入。
Check(x) ==
    /\ w[x].st = "check"
    /\ w' = [w EXCEPT ![x] = IF @.todo = {} \/ (Skip /\ mark >= @.pos)
                             THEN [@ EXCEPT !.st = "ready", !.todo = {}, !.acted = IF Settle THEN w[x].pos ELSE 0]
                             ELSE [@ EXCEPT !.st = "after"]]
    /\ UNCHANGED <<out, net, side, mark, cutRaw, lost, faults>>
\* 分区空闲时写一帧来源区间为空的帧，使旧的末帧可以裁剪。末帧已经为空时不再写。
Blank(x) == out # <<>> /\ out[Len(out)].to >= out[Len(out)].from /\ w[x].pos = N
Send(x) ==
    /\ w[x].st = "ready" /\ (w[x].pos < N \/ Blank(x))
    /\ IF w[x].pos < cutRaw THEN w' = [w EXCEPT ![x] = Off] /\ UNCHANGED net
       ELSE \E to \in (IF w[x].pos = N THEN {N} ELSE w[x].pos+1..N) :
            LET q == [by |-> x, exp |-> w[x].tail, from |-> w[x].pos+1, to |-> to, val |-> x] IN
            net' = net \cup {q} /\ w' = [w EXCEPT ![x].st = "wait", ![x].sent = {q}]
    /\ UNCHANGED <<out, side, mark, cutRaw, lost, faults>>
\* 服务端比较末尾序号后追加。确认可能丢失，迟到的确认不匹配当前尝试时被忽略。
Arrive(q) ==
    /\ q \in net /\ net' = net \ {q}
    /\ LET ok == ~Fence \/ q.exp = Len(out)
           heard == w[q.by].st = "wait" /\ q \in w[q.by].sent
           next == IF ok THEN [w[q.by] EXCEPT !.st = IF Wait /\ q.to >= q.from THEN "after" ELSE "ready", !.tail = Len(out)+1,
                                             !.pos = q.to, !.sent = {}, !.todo = @ \cup (q.from..q.to)]
                   ELSE Off IN
       /\ out' = (IF ok THEN Append(out, [from |-> q.from, to |-> q.to, val |-> q.val]) ELSE out)
       /\ lost' = (lost /\ ~ok)
       /\ \/ /\ w' = IF heard THEN [w EXCEPT ![q.by] = next] ELSE w
             /\ mark' = IF ok /\ heard /\ ~After THEN Max(mark, q.to) ELSE mark
             /\ UNCHANGED faults
          \/ /\ faults < 2 /\ faults' = faults+1 /\ UNCHANGED <<w, mark>>
    /\ UNCHANGED <<side, cutRaw>>
Drop(q) ==
    /\ q \in net /\ faults < 2 /\ faults' = faults+1 /\ net' = net \ {q}
    /\ UNCHANGED <<out, w, side, mark, cutRaw, lost>>
\* 没有收到确认时结果未知，重新读取末帧再决定。请求仍在途时也可能超时，占用一次故障。
Timeout(x) ==
    /\ w[x].st = "wait"
    /\ LET live == w[x].sent \subseteq net IN
       /\ live => faults < 2
       /\ faults' = IF live THEN faults+1 ELSE faults
    /\ w' = [w EXCEPT ![x] = IF Reread THEN Off ELSE [w[x] EXCEPT !.st = "ready", !.tail = Len(out), !.sent = {}]]
    /\ UNCHANGED <<out, net, side, mark, cutRaw, lost>>
\* 执行去重记录、设备应答和死信。补做需要原始帧，已裁剪时重新核对来源位置记录。
Finish(x) ==
    /\ w[x].todo # {} /\ w[x].st \in (IF Wait THEN {"after"} ELSE {"after","ready","wait"})
    /\ IF \E i \in w[x].todo : i <= cutRaw
       THEN w' = [w EXCEPT ![x].st = "check"] /\ UNCHANGED side
       ELSE /\ side' = side \cup w[x].todo
            /\ w' = [w EXCEPT ![x].todo = {}, ![x].acted = w[x].pos, ![x].st = IF @ = "after" THEN "ready" ELSE @]
    /\ UNCHANGED <<out, net, mark, cutRaw, lost, faults>>
\* 来源位置记录每秒写入一次，可以落后多帧。写入以键的版本为条件，落后的副本不能让它倒退。
Save(x) ==
    /\ w[x].acted > mark /\ mark' = w[x].acted
    /\ UNCHANGED <<out, w, net, side, cutRaw, lost, faults>>
\* 正常停止等价于先完成 Finish 和 Save 再退出，不单独表示。Drain 为假时停止信号取消了动作，却仍按已完成保存位置。
Cancel(x) ==
    /\ ~Drain /\ w[x].st = "after" /\ faults < 2 /\ faults' = faults+1
    /\ mark' = Max(mark, w[x].pos) /\ w' = [w EXCEPT ![x] = Off]
    /\ UNCHANGED <<out, net, side, cutRaw, lost>>
Crash(x) ==
    /\ w[x].st # "off" /\ faults < 2 /\ faults' = faults+1 /\ w' = [w EXCEPT ![x] = Off]
    /\ UNCHANGED <<out, net, side, mark, cutRaw, lost>>
\* 原始日志只裁到最后一个完整处理的原始帧。标准化日志始终保留末帧，更早的帧不影响恢复，不单独表示。
Trim ==
    /\ cutRaw' = Max(cutRaw, IF mark = 1 THEN (IF Whole THEN 0 ELSE 2) ELSE mark)
    /\ lost' = (lost \/ (~Keep /\ out # <<>>))
    /\ <<cutRaw', lost'>> # <<cutRaw, lost>>
    /\ UNCHANGED <<out, w, net, side, mark, faults>>
Next == Trim \/ (\E q \in net : Arrive(q) \/ Drop(q))
        \/ \E x \in Writers : Load(x) \/ Check(x) \/ Send(x) \/ Timeout(x) \/ Finish(x) \/ Save(x) \/ Crash(x) \/ Cancel(x)
Spec == Init /\ [][Next]_vars /\ WF_vars(\E q \in net : Arrive(q))
        /\ \A x \in Writers : /\ WF_vars(Load(x)) /\ WF_vars(Check(x)) /\ WF_vars(Send(x))
                              /\ WF_vars(Timeout(x)) /\ WF_vars(Finish(x)) /\ WF_vars(Save(x))
\* 每帧紧接上一帧的来源位置，不重复，不跳过。
Contiguous == \A i \in 1..Len(out) : out[i].from = IF i = 1 THEN 1 ELSE out[i-1].to+1
\* 同一来源位置只有一个结果，配置变化和接管都不改变它。
Fixed == \A i, j \in 1..Len(out) : (out[i].from..out[i].to) \cap (out[j].from..out[j].to) # {} => out[i].val = out[j].val
\* 已裁剪的来源都有结果，并已完成提交后动作。
Kept == 1..cutRaw \subseteq side
\* 每个来源位置最终写入标准化日志，并完成提交后动作。来源位置记录最终追上，否则窗口一直等待。
Answered == <>(End = N /\ side = 1..N /\ mark = N)
=============================================================================
