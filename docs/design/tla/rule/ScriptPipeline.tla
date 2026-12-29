-------------------------- MODULE ScriptPipeline --------------------------
\* script.md §6.2、7.2 与 ADR-0048。services/script/internal/data/executor/{pool,session,stream}.go。
\* 超时强制结束，退出时保留已经写出的结果，提前结束不能把未完成输入交给下一批。
\* 只取单槽三条输入。省略编译、内存计量、具体时钟、换进程耗时及调用者取消后的输出。
EXTENDS Naturals
CONSTANT Fault
VARIABLES slot, sent, written, taken, lost
vars == <<slot, sent, written, taken, lost>>

Init ==
    /\ slot = "busy" /\ sent = 1 /\ written = 0 /\ taken = 0 /\ lost = FALSE

\* 首条响应被读出后才提前送入。written 和 taken 是已写、已归因的前缀长度。
Write ==
    /\ slot = "busy" /\ written < sent
    /\ written' = written + 1
    /\ UNCHANGED <<slot, sent, taken, lost>>

Take ==
    /\ slot \in {"busy", "dead"} /\ taken < written
    /\ taken' = taken + 1
    /\ sent' = IF slot = "busy" THEN 3 ELSE sent
    /\ UNCHANGED <<slot, written, lost>>

Timeout ==
    /\ slot = "busy" /\ written < sent /\ written = taken
    /\ slot' = "overdue"
    /\ UNCHANGED <<sent, written, taken, lost>>

Kill ==
    /\ slot = "overdue" /\ Fault # "interruptOnly"
    /\ slot' = "dead"
    /\ UNCHANGED <<sent, written, taken, lost>>

Exit ==
    /\ slot = "busy" /\ written < sent
    /\ slot' = "dead"
    /\ UNCHANGED <<sent, written, taken, lost>>

\* 读完退出前写出的结果，第一条未返回的记失败，剩余条目交给新进程。
Replace ==
    /\ slot = "dead"
    /\ taken = written \/ Fault = "skipDrain"
    /\ lost' = (lost \/ taken # written)
    /\ taken' = taken + 1
    /\ written' = taken'
    /\ sent' = IF taken' < 3 THEN taken' + 1 ELSE taken'
    /\ slot' = "busy"

Release ==
    /\ slot = "busy"
    /\ slot' = IF taken < sent /\ Fault # "reuse" THEN "retired" ELSE "idle"
    /\ UNCHANGED <<sent, written, taken, lost>>

Next == Write \/ Take \/ Exit \/ Timeout \/ Kill \/ Replace \/ Release
Spec == Init /\ [][Next]_vars /\ WF_vars(Kill)

TypeOK ==
    /\ slot \in {"busy", "dead", "overdue", "idle", "retired"}
    /\ taken \in 0..written /\ written \in 0..sent /\ sent \in 1..3 /\ lost \in BOOLEAN
NoLostReply == ~lost
CleanSlot == slot = "idle" => taken = sent
OverdueStops == (slot = "overdue") ~> (slot = "dead")
=============================================================================
