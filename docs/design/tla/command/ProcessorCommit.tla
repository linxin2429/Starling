----------------------------- MODULE ProcessorCommit -----------------------------
\* processor §6.4–6.5、§6.8、§7.2，data-plane §12.1–12.2。
\* services/processor/internal/biz/{pipeline,publish,dedup,script}.go。
\* 应答和窗口写入必须晚于所有派生事件的确认，转存须先确认再 ack 原信封。
\* P2 单条合法信封及两条确定 mid 的派生事件，省略脚本内容、窗口分桶、P3 选版。
EXTENDS FiniteSets

CONSTANT Fault
Streams == {"uplink", "retry"}
Events == {"first", "second"}
VARIABLES pc, ack, durable, window, replied
vars == <<pc, ack, durable, window, replied>>

Init ==
    /\ pc = [s \in Streams |-> "idle"]
    /\ ack = [s \in Streams |-> {}]
    /\ durable = {} /\ window = FALSE /\ replied = FALSE

\* 转存已经生效但 PubAck 丢失时，两个消费者可能同时处理同一信封。
Start(s) ==
    /\ s = "uplink" \/ "retry" \in durable
    /\ pc[s] \in {"idle", "done"}
    /\ pc' = [pc EXCEPT ![s] = IF window THEN "reply" ELSE "publish"]
    /\ ack' = [ack EXCEPT ![s] = {}]
    /\ UNCHANGED <<durable, window, replied>>

Publish(s, e, outcome) ==
    /\ pc[s] = "publish" /\ e \notin ack[s]
    /\ durable' = IF outcome = "fail" THEN durable ELSE durable \cup {e}
    /\ ack' = [ack EXCEPT ![s] = IF outcome = "ack" THEN @ \cup {e} ELSE @]
    /\ pc' = [pc EXCEPT ![s] = IF outcome = "ack" THEN "publish" ELSE "idle"]
    /\ UNCHANGED <<window, replied>>

Complete(s, saved) ==
    /\ pc[s] = "publish"
    /\ ack[s] = Events \/ (Fault = "partial" /\ ack[s] # {})
    /\ pc' = [pc EXCEPT ![s] = "reply"]
    /\ window' = (window \/ saved)
    /\ UNCHANGED <<ack, durable, replied>>

Reply(s) ==
    /\ pc[s] = "reply"
    /\ replied' = TRUE
    /\ pc' = [pc EXCEPT ![s] = "commit"]
    /\ UNCHANGED <<ack, durable, window>>

\* 解码或应答编码遇到平台侧故障，原信封转存；重试流不得再次转存。
Transfer(outcome) ==
    /\ pc["uplink"] \in {"publish", "reply"}
    /\ pc["uplink"] = "reply" \/ ack["uplink"] = {}
    /\ durable' = IF outcome = "fail" THEN durable ELSE durable \cup {"retry"}
    /\ pc' = [pc EXCEPT !["uplink"] =
             IF outcome = "ack" \/ Fault = "earlyTransfer" THEN "commit" ELSE "idle"]
    /\ UNCHANGED <<ack, window, replied>>

Confirm(s) ==
    /\ pc[s] = "commit"
    /\ pc' = [pc EXCEPT ![s] = "done"]
    /\ UNCHANGED <<ack, durable, window, replied>>

Crash(s) ==
    /\ pc[s] \notin {"idle", "done"}
    /\ pc' = [pc EXCEPT ![s] = "idle"] /\ ack' = [ack EXCEPT ![s] = {}]
    /\ UNCHANGED <<durable, window, replied>>

LoseWindow ==
    /\ window /\ window' = FALSE
    /\ UNCHANGED <<pc, ack, durable, replied>>

Next ==
    \/ \E s \in Streams : Start(s) \/ Reply(s) \/ Confirm(s) \/ Crash(s)
                           \/ (\E saved \in BOOLEAN : Complete(s, saved))
    \/ \E outcome \in {"ack", "unknown", "fail"} :
          Transfer(outcome) \/ (\E s \in Streams, e \in Events : Publish(s, e, outcome))
    \/ LoseWindow
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ pc \in [Streams -> {"idle", "publish", "reply", "commit", "done"}]
    /\ ack \in [Streams -> SUBSET Events]
    /\ durable \subseteq Events \cup {"retry"}
    /\ window \in BOOLEAN /\ replied \in BOOLEAN
CompleteBeforeReply == (window \/ replied) => Events \subseteq durable
DurableBeforeAck ==
    \A s \in Streams : pc[s] = "done" =>
        (Events \subseteq durable \/ (s = "uplink" /\ "retry" \in durable))
==================================================================================
