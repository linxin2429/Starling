------------------------------ MODULE TimerResend ------------------------------
\* command §6.2 离线补发的登记键，scheduler §5.3 同版再登记的返回值。
\* services/command/internal/biz/queue.go 的 Online、recheckSession、resend，
\* services/scheduler/internal/biz/decide.go。
\* 一台设备、一代会话。A 在离线时入队，C 入队后发现设备已上线，须复核会话并登记。
\* 检查直接登记成功时 C 一定留有触发点，且队首定时器到期前不得改用指令键绕过 A。
\* 没有检查：登记失败后由意图表补登记时不改用指令键，队首已到期但投递停顿时 C 可能先写出。
\* 省略分页、限速和进程退出。兜底的周期核对另见 CommandQueue。
EXTENDS Naturals

CONSTANT Fault
\* head 为设备键，从队首补发。own 为指令键，从 C 开始补发。
Keys == {"head", "own"}
VARIABLES timer, published, messages, queue, command, bypassed
vars == <<timer, published, messages, queue, command, bypassed>>

Init ==
    /\ timer = [k \in Keys |-> "none"] /\ published = [k \in Keys |-> FALSE]
    /\ messages = {} /\ queue = {"A"} /\ command = "new" /\ bypassed = FALSE

Create(t, k) == [t EXCEPT ![k] = IF @ = "none" THEN "wait" ELSE @]

\* 上线事件可以重投。队首键已登记时，任何返回值都算完成。
Online ==
    /\ queue # {} /\ timer' = Create(timer, "head")
    /\ UNCHANGED <<published, messages, queue, command, bypassed>>

Enqueue ==
    /\ command = "new" /\ command' = "queued" /\ queue' = queue \cup {"C"}
    /\ UNCHANGED <<timer, published, messages, bypassed>>

\* always 一律拒绝同版再登记。content 在标记之前把同内容的登记都当作重试，返回原 ID。
Rejected ==
    timer["head"] \in CASE Fault = "always" -> {"wait", "due", "done"}
                        [] Fault = "content" -> {"done"}
                        [] OTHER -> {"due", "done"}

Recheck ==
    /\ command = "queued" /\ command' = "checked"
    /\ timer' = Create(timer, IF Rejected THEN "own" ELSE "head")
    /\ bypassed' = (bypassed \/ (Rejected /\ timer["head"] = "wait"))
    /\ UNCHANGED <<published, messages, queue>>

Expire(k) ==
    /\ timer[k] = "wait" /\ timer' = [timer EXCEPT ![k] = "due"]
    /\ UNCHANGED <<published, messages, queue, command, bypassed>>

\* 收到 PubAck 与标记已到期之间可以隔着换主，也可以重复发布。
Publish(k) ==
    /\ timer[k] = "due"
    /\ messages' = messages \cup {k} /\ published' = [published EXCEPT ![k] = TRUE]
    /\ UNCHANGED <<timer, queue, command, bypassed>>

Mark(k) ==
    /\ timer[k] = "due" /\ published[k] /\ timer' = [timer EXCEPT ![k] = "done"]
    /\ UNCHANGED <<published, messages, queue, command, bypassed>>

\* 补发把起点之后的成员全部写出。消息未确认时保留，可以重投。
Resend(k, acked) ==
    /\ k \in messages
    /\ queue' = IF k = "head" THEN {} ELSE queue \ {"C"}
    /\ messages' = IF acked THEN messages \ {k} ELSE messages
    /\ UNCHANGED <<timer, published, command, bypassed>>

Next ==
    \/ Online \/ Enqueue \/ Recheck
    \/ \E k \in Keys : Expire(k) \/ Publish(k) \/ Mark(k) \/ \E acked \in BOOLEAN : Resend(k, acked)
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ timer \in [Keys -> {"none", "wait", "due", "done"}] /\ published \in [Keys -> BOOLEAN]
    /\ messages \subseteq Keys /\ queue \subseteq {"A", "C"}
    /\ command \in {"new", "queued", "checked"} /\ bypassed \in BOOLEAN

\* 已发布但未标记的行可能不再发布，只有消息本身才是触发依据。
Pending(k) == timer[k] = "wait" \/ (timer[k] = "due" /\ ~published[k]) \/ k \in messages
Covered == command = "checked" /\ "C" \in queue => \E k \in Keys : Pending(k)
NoBypass == ~bypassed
================================================================================
