-------------------------------- MODULE Ping --------------------------------
\* connector §16.3。Client.read 在固定头后分流，Server.replyPing 在响应后分派完成回调。
\* 一次合法心跳、可选读钩子拒绝、并发断开与一个可发送的暂存报文。
\* 写锁内的单包写入抽象成原子成功或失败，不模拟字节、实际时钟和网络调度。
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLES needHook, reject, stage, terminal, wire, notified
v == <<needHook, reject, stage, terminal, wire, notified>>

Init == /\ needHook \in BOOLEAN /\ reject \in BOOLEAN
        /\ stage = "header" /\ terminal = FALSE /\ wire = <<>> /\ notified = FALSE

Route == /\ stage = "header"
         /\ stage' = IF needHook /\ Fault # "skip" THEN "hook" ELSE "reply"
         /\ UNCHANGED <<needHook, reject, terminal, wire, notified>>
Hook == /\ stage = "hook" /\ stage' = IF reject THEN "end" ELSE "reply"
        /\ UNCHANGED <<needHook, reject, terminal, wire, notified>>
Stop == /\ ~terminal /\ terminal' = TRUE
        /\ wire' = Append(wire, "DISCONNECT") /\ UNCHANGED <<needHook, reject, stage, notified>>
Write == /\ stage \in {"reply", "pending"}
         /\ UNCHANGED <<needHook, reject, notified>>
         /\ \/ /\ (~terminal \/ Fault = "late")
               /\ wire' = Append(wire, IF stage = "reply" THEN "PONG" ELSE "PUBLISH")
               /\ stage' = IF stage = "reply" THEN "sent" ELSE "end"
               /\ UNCHANGED terminal
            \/ /\ terminal' = TRUE /\ stage' = "end" /\ UNCHANGED wire
\* 一个在 OnPacketSent 中才启用的完成钩子。提前决定是否通知会漏过它。
Notify == /\ stage = "sent" /\ notified' = (Fault # "stale")
          /\ stage' = IF Fault = "drop" THEN "end" ELSE "pending"
          /\ UNCHANGED <<needHook, reject, terminal, wire>>
Step == Route \/ Hook \/ Write \/ Notify
Spec == Init /\ [][Step \/ Stop]_v /\ WF_v(Step)

RespectHook == (needHook /\ reject) => (\A i \in 1..Len(wire) : wire[i] # "PONG")
Last == \A i \in 1..Len(wire) : wire[i] = "DISCONNECT" => i = Len(wire)
AfterSend == (stage = "sent") ~> notified
Progress == (stage = "reply") ~> (terminal \/ (stage = "end" /\ wire = <<"PONG","PUBLISH">>))
=============================================================================
