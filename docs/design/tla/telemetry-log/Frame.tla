------------------------------- MODULE Frame -------------------------------
\* telemetry-log §4.1，接入节点把同分区的上报攒成帧。
\* 两条上报、一个分区，封帧与接收可交错。请求可以丢失、迟到或丢失确认，进程可以退出一次。
\* 省略压缩、长度上限、单连接的 PUBACK 次序（connector §6.7.1）和去重窗口的时长。
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Early, Rebuild, Clear
VARIABLES open, sealing, frames, net, log, answer, received, tries, faults, up
vars == <<open, sealing, frames, net, log, answer, received, tries, faults, up>>
Msgs == {1,2}
\* 帧编号按产生次序分配，frames[i] 是第 i 帧的内容，net 是仍可能到达服务端的请求。
Ids == 1..Len(frames)
Stored(m) == {i \in 1..Len(log) : m \in frames[log[i]]}
Init ==
    /\ open = {} /\ sealing = {} /\ frames = <<>> /\ net = {} /\ log = <<>>
    /\ answer = [m \in Msgs |-> "none"] /\ received = {} /\ tries = <<>>
    /\ faults = 0 /\ up = TRUE
Receive(m) ==
    /\ up /\ m \notin received
    /\ received' = received \cup {m} /\ open' = open \cup {m}
    /\ answer' = IF Early THEN [answer EXCEPT ![m] = "ok"] ELSE answer
    /\ UNCHANGED <<sealing, frames, net, log, tries, faults, up>>
\* 封帧先取快照再摘下缓冲。破坏配置在摘下时清空整个缓冲，丢掉两步之间加入的上报。
Snapshot ==
    /\ up /\ sealing = {} /\ open # {}
    /\ sealing' = open
    /\ UNCHANGED <<open, frames, net, log, answer, received, tries, faults, up>>
Seal ==
    /\ up /\ sealing # {}
    /\ frames' = Append(frames, sealing) /\ tries' = Append(tries, 1)
    /\ net' = net \cup {Len(frames)+1}
    /\ open' = IF Clear THEN {} ELSE open \ sealing
    /\ sealing' = {}
    /\ UNCHANGED <<log, answer, received, faults, up>>
\* 服务端按帧编号去重。确认丢失时结果对接入节点未知，请求仍留在 net 表示还可能再次到达。
Arrive(i) ==
    /\ i \in net
    /\ log' = IF \E j \in 1..Len(log) : log[j] = i THEN log ELSE Append(log, i)
    /\ \/ /\ net' = net \ {i}
          /\ answer' = IF up THEN [m \in Msgs |-> IF m \in frames[i] /\ answer[m] = "none" THEN "ok" ELSE answer[m]]
                       ELSE answer
          /\ UNCHANGED faults
       \/ /\ faults < 2 /\ faults' = faults+1
          /\ UNCHANGED <<net, answer>>
    /\ UNCHANGED <<open, sealing, frames, received, tries, up>>
Drop(i) ==
    /\ i \in net /\ faults < 2 /\ faults' = faults+1 /\ net' = net \ {i}
    /\ UNCHANGED <<open, sealing, frames, log, answer, received, tries, up>>
\* 单次尝试到时。重试沿用原帧编号与内容，次数用尽后逐条否定确认。
Pending(i) == \E m \in frames[i] : answer[m] = "none"
Retry(i) ==
    /\ up /\ i \in Ids /\ Pending(i) /\ tries[i] < 2
    /\ IF Rebuild
       THEN /\ frames' = Append(frames, frames[i]) /\ tries' = Append([tries EXCEPT ![i] = 2], 2)
            /\ net' = net \cup {Len(frames)+1}
       ELSE /\ tries' = [tries EXCEPT ![i] = 2] /\ net' = net \cup {i} /\ UNCHANGED frames
    /\ UNCHANGED <<open, sealing, log, answer, received, faults, up>>
Expire(i) ==
    /\ up /\ i \in Ids /\ Pending(i) /\ tries[i] = 2
    /\ answer' = [m \in Msgs |-> IF m \in frames[i] /\ answer[m] = "none" THEN "fail" ELSE answer[m]]
    /\ UNCHANGED <<open, sealing, frames, net, log, received, tries, faults, up>>
Crash ==
    /\ up /\ faults < 2 /\ faults' = faults+1 /\ up' = FALSE /\ open' = {} /\ sealing' = {}
    /\ UNCHANGED <<frames, net, log, answer, received, tries>>
Next ==
    \/ Snapshot \/ Seal \/ Crash \/ (\E m \in Msgs : Receive(m))
    \/ \E i \in Ids : Arrive(i) \/ Drop(i) \/ Retry(i) \/ Expire(i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Snapshot) /\ WF_vars(Seal)
        /\ \A i \in 1..4 : WF_vars(i \in Ids /\ Arrive(i)) /\ WF_vars(Retry(i)) /\ WF_vars(Expire(i))
\* 肯定确认的上报已在日志中。
Durable == \A m \in Msgs : answer[m] = "ok" => Stored(m) # {}
\* 重试不会让同一次接收在日志中出现两次。
Single == \A m \in Msgs : Cardinality(Stored(m)) <= 1
\* 收到的上报最终有结果，除非进程退出（连接随之断开，设备重发）。
Answered == \A m \in Msgs : (m \in received) ~> (answer[m] # "none" \/ ~up)
=============================================================================
