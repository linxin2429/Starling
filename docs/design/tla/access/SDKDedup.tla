------------------------------ MODULE SDKDedup ------------------------------
\* device-sdk §6.4、§7、§8.1，sdk/device-go/dedup/{store,file}.go。
\* 同一方法和 id 的服务调用可重复投递，文件模式、未过期且未淘汰。
\* 先持久化开始记录才能执行，中断后不再执行。省略文件重写与报文编码。
EXTENDS Naturals
CONSTANTS FailClosed, RestoreBegin
VARIABLES disk, memory, effects, reply
vars == <<disk, memory, effects, reply>>

Init == disk = "none" /\ memory = "empty" /\ effects = 0 /\ reply = "none"

Deliver ==
    /\ memory = "empty"
    /\ memory' = "begin"
    /\ UNCHANGED <<disk, effects, reply>>

\* 持久写失败时文件可能有完整记录，也可能缺失。失败应答不启动服务。
Persist(ok) ==
    /\ memory = "begin"
    /\ disk' \in IF ok THEN {"began"} ELSE {"none", "began"}
    /\ memory' = IF ok \/ ~FailClosed THEN "ready" ELSE "error"
    /\ UNCHANGED <<effects, reply>>

Execute ==
    /\ memory = "ready" /\ effects < 2
    /\ memory' = "running" /\ effects' = effects + 1
    /\ UNCHANGED <<disk, reply>>

\* 尚未执行时停止或等待队列已满则应答 429，服务超时也作为完成写入。
Complete ==
    /\ memory \in {"running", "ready", "error"}
    /\ disk' \in {disk, "done"}
    /\ memory' = "done"
    /\ reply' = CASE memory = "ready" -> "busy"
                   [] memory = "error" -> "error"
                   [] OTHER -> "result"
    /\ UNCHANGED effects

Restart ==
    /\ memory' = CASE disk = "done" -> "done"
                    [] disk = "began" /\ RestoreBegin -> "interrupted"
                    [] OTHER -> "empty"
    /\ reply' = IF disk = "done" THEN reply ELSE "none"
    /\ UNCHANGED <<disk, effects>>

\* 没有名额、重复投递、重发已有应答不增加执行次数，归入停顿步。
Next == Deliver \/ (\E ok \in BOOLEAN : Persist(ok)) \/ Execute \/ Complete \/ Restart
Spec == Init /\ [][Next]_vars
AtMostOnce == effects <= 1
=============================================================================
