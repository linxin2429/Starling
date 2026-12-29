-------------------------- MODULE BusinessSequence --------------------------
\* device-sdk §6.4，sdk/device-go/business_sequence_test.go。
\* 一台设备、一路计量、两个序号，每个序号可能收到两种增量。互斥锁串行化处理函数。
\* 每次都允许重投，含缓存失效、重启后到达。省略传输、真实文件系统及外部硬件。
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLES saved, pending, effects, reply, turn
vars == <<saved, pending, effects, reply, turn>>
Zero == [seq |-> 0, delta |-> 0, total |-> 0]
Init ==
    /\ saved = Zero /\ pending = Zero /\ effects = <<>>
    /\ reply = Zero /\ turn = FALSE

\* 文件已替换，目录尚未同步。此前失败的请求未产生业务效果。
Replace(n, d) ==
    /\ pending = Zero
    /\ n = saved.seq + 1 \/ Fault = "unchecked"
    /\ Len(effects) < 3
    /\ pending' = [seq |-> n, delta |-> d, total |-> saved.total + d]
    /\ reply' = IF Fault = "early" THEN pending' ELSE reply
    /\ UNCHANGED <<saved, effects, turn>>

\* 同步完成后才可确认。超时、重启可使回复丢失，下一次读前也可以完成上次同步。
\* effects 仅供核对，每个实际持久化的增量记一次。
Sync ==
    /\ pending # Zero
    /\ IF Fault = "stall" THEN UNCHANGED <<saved, effects, reply>>
       ELSE /\ saved' = IF Fault = "split" THEN [saved EXCEPT !.total = pending.total] ELSE pending
            /\ effects' = Append(effects, pending)
            /\ reply' \in {pending, reply}
    /\ pending' = Zero /\ turn' = ~turn

\* 未同步的替换在掉电后可以消失，也可以经 Sync 持久化但没有应答。
Lose ==
    /\ pending # Zero /\ pending' = Zero
    /\ UNCHANGED <<saved, effects, reply, turn>>

Repeat(n, d) ==
    /\ pending = Zero /\ n = saved.seq
    /\ d = saved.delta \/ Fault = "conflict"
    /\ reply' = [saved EXCEPT !.delta = d]
    /\ turn' = IF n = 2 THEN ~turn ELSE turn
    /\ UNCHANGED <<saved, effects, pending>>

Next == Sync \/ Lose \/ (\E n, d \in 1..2 : Replace(n, d) \/ Repeat(n, d))
Spec == Init /\ [][Next]_vars

Prefix ==
    /\ saved = IF effects = <<>> THEN Zero ELSE effects[Len(effects)]
    /\ \A i \in 1..Len(effects) :
           /\ effects[i].seq = i
           /\ effects[i].total = effects[i].delta + (IF i = 1 THEN 0 ELSE effects[i-1].total)
DurableReply ==
    reply = Zero \/ (reply.seq \in 1..Len(effects) /\ effects[reply.seq] = reply)
\* 稳定提供下一条连续写入，或在完成后持续重查第二笔，且存储持续正常完成同步。
Progress == ([]<>turn /\ []<>~turn) => <> (saved.seq = 2)
============================================================================
