---------------------------- MODULE Admission ----------------------------
\* connector.md §6.7。一个字节等待者、读循环和可能同步执行的 QoS1 回调。
\* 省略真实超时长度、读错误与重试，后两项由 PublishBytes 覆盖。
CONSTANT Fault
VARIABLES phase, held, reader, callback
vars == <<phase, held, reader, callback>>
Init == /\ phase = "wait" /\ held = FALSE /\ reader = FALSE /\ callback = FALSE
Acquire == /\ phase = "wait" /\ phase' = "active" /\ held' = TRUE
           /\ reader' = TRUE /\ callback' = TRUE
Timeout == /\ phase = "wait"
           /\ phase' = IF Fault = "socketOnly" THEN "wait" ELSE "expired"
           /\ UNCHANGED <<held,reader,callback>>
AfterPublish == /\ reader /\ reader' = FALSE /\ held' = callback
                /\ UNCHANGED <<phase,callback>>
Ack == /\ callback /\ callback' = FALSE /\ held' = (reader /\ Fault # "earlyAck")
       /\ UNCHANGED <<phase,reader>>
Next == Acquire \/ Timeout \/ AfterPublish \/ Ack
Spec == Init /\ [][Next]_vars /\ WF_vars(Timeout) /\ WF_vars(AfterPublish) /\ WF_vars(Ack)
Both == held = (reader \/ callback)
Terminates == <>(phase # "wait" /\ ~held)
=============================================================================
