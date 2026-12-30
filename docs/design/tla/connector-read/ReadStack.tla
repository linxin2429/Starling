------------------------------ MODULE ReadStack ------------------------------
\* connector §16.3。mochi Server.EstablishConnection 与 Client.read 的同步分派。
\* 两条连接各有握手和一次读处理，共享一个工作协程。Stop 表示连接并发关闭，
\* Shutdown 停服。接收和发送同时就绪才交接，未交接或无空闲工作协程则原地处理。
\* 省略报文字节和真实超时，业务调用及网络 I/O 最终成功或失败。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES phase, frame, closed, busy, slots, failed, stopping, exited
v == <<phase, frame, closed, busy, slots, failed, stopping, exited>>
C == {1, 2}
Init == /\ phase = [c \in C |-> "start"] /\ frame = [c \in C |-> 1]
        /\ closed = {} /\ busy = {} /\ slots = {} /\ failed = {}
        /\ stopping = FALSE /\ exited = FALSE

Start(c) ==
    /\ phase[c] = "start"
    /\ phase' = [phase EXCEPT ![c] = "wait"]
    /\ slots' \in IF ~exited /\ (slots = {} \/ Fault = "extra")
                 THEN {slots, slots \cup {c}} ELSE {slots}
    /\ busy' = busy \cup {c}
    /\ UNCHANGED <<frame, closed, failed, stopping, exited>>

Stop(c) ==
    /\ c \notin closed /\ closed' = closed \cup {c}
    /\ UNCHANGED <<phase, frame, busy, slots, failed, stopping, exited>>

Shutdown == /\ ~stopping /\ stopping' = TRUE
            /\ UNCHANGED <<phase, frame, closed, busy, slots, failed, exited>>
Exit == /\ stopping /\ ~exited /\ Fault # "hang"
        /\ slots \cap busy = {} \/ Fault = "abandon"
        /\ exited' = TRUE
        /\ UNCHANGED <<phase, frame, closed, busy, slots, failed, stopping>>

Finish(c) ==
    /\ c \in busy /\ busy' = busy \ {c}
    /\ failed' \in {failed, failed \cup {c}}
    /\ UNCHANGED <<phase, frame, closed, slots, stopping, exited>>

Join(c) ==
    /\ phase[c] = "wait"
    /\ c \notin busy \/ (c \in slots /\ c \in closed /\ Fault = "early")
    /\ slots' = IF Fault = "leak" THEN slots ELSE slots \ {c}
    /\ LET last == c \in closed \/ (c \in failed /\ Fault # "ignore") \/ frame[c] = 2
       IN /\ phase' = [phase EXCEPT ![c] = IF last THEN "done" ELSE "start"]
          /\ frame' = [frame EXCEPT ![c] = IF last THEN @ ELSE @ + 1]
    /\ UNCHANGED <<closed, busy, failed, stopping, exited>>

Step == \E c \in C : Start(c) \/ Finish(c) \/ Join(c)
Spec == Init /\ [][Step \/ (\E c \in C : Stop(c)) \/ Shutdown \/ Exit]_v
        /\ WF_v(Step) /\ WF_v(Exit)
Bound == Cardinality(slots) <= 1
WaitForReturn == \A c \in busy : phase[c] = "wait"
Propagate == \A c \in failed : phase[c] # "start"
Release == <>((\A c \in C : phase[c] = "done") /\ slots = {})
NoAbandon == exited => slots \cap busy = {}
Terminate == stopping ~> exited
=============================================================================
