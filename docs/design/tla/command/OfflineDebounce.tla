--------------------------- MODULE OfflineDebounce ---------------------------
\* processor §6.7，data-plane §5.2 和 §12.1，services/processor/internal/biz/status.go。
\* 防抖超时不得提前确认，迟到的到期消息以计划时刻判定，旧断开不能覆盖新上线。
\* 一台设备两代会话。省略时钟误差的数值、第二次断开的处理和日志条数。
EXTENDS Naturals

CONSTANT Fault
VARIABLES clock, link, timer, envelope, events, status, sawNew, lostLate
vars == <<clock, link, timer, envelope, events, status, sawNew, lostLate>>

\* 时钟 0 为到期前，1 为到期至 1 秒容差内，2 为容差后。状态按 Online(1)、Offline(1)、Online(2) 排序。
Init ==
    /\ clock = 0 /\ link = "absent" /\ timer = "none" /\ envelope = "pending"
    /\ events = {} /\ status = 1 /\ sawNew = FALSE /\ lostLate = FALSE

Tick ==
    /\ clock < 2 /\ clock' = clock + 1
    /\ UNCHANGED <<link, timer, envelope, events, status, sawNew, lostLate>>

Reconnect ==
    /\ link = "absent"
    /\ link' = IF clock = 2 THEN "late" ELSE "inTime"
    /\ UNCHANGED <<clock, timer, envelope, events, status, sawNew, lostLate>>

DropAgain ==
    /\ link \in {"late", "inTime"} /\ link' = "gone"
    /\ UNCHANGED <<clock, timer, envelope, events, status, sawNew, lostLate>>

Online ==
    /\ link # "absent" /\ events' = events \cup {3}
    /\ UNCHANGED <<clock, link, timer, envelope, status, sawNew, lostLate>>

Cancel ==
    /\ link # "absent" /\ timer \notin {"fired", "canceled"}
    /\ timer' = IF timer = "pending" /\ clock > 0 THEN "fired" ELSE "canceled"
    /\ UNCHANGED <<clock, link, envelope, events, status, sawNew, lostLate>>

\* 登记超时，无论 scheduler 已经提交与否都须走相同的降级分支。
Schedule(result) ==
    /\ envelope = "pending" /\ clock = 0
    /\ timer' = IF timer = "none" /\ result # "lostBefore" THEN "pending" ELSE timer
    /\ envelope' = IF result = "ok" \/ Fault = "earlyAck" THEN "acked" ELSE "fallback"
    /\ UNCHANGED <<clock, link, events, status, sawNew, lostLate>>

Degrade ==
    /\ envelope = "fallback"
    /\ events' = events \cup {2} /\ envelope' = "acked"
    /\ UNCHANGED <<clock, link, timer, status, sawNew, lostLate>>

Fire ==
    /\ timer = "pending" /\ clock > 0 /\ timer' = "fired"
    /\ UNCHANGED <<clock, link, envelope, events, status, sawNew, lostLate>>

\* 断开信封重投时已过计划时刻则直接复核。定时器到期后重投和积压恢复仍用同一时刻。
Decide(source, readable) ==
    /\ clock > 0
    /\ IF source = "timer" THEN timer = "fired" ELSE envelope = "pending"
    /\ LET skip == readable /\ (link = "inTime" \/ (link = "late" /\ Fault = "now"))
       IN  /\ events' = IF skip THEN events ELSE events \cup {2}
           /\ lostLate' = (lostLate \/ (skip /\ link = "late"))
    /\ envelope' = IF source = "timer" THEN envelope ELSE "checked"
    /\ UNCHANGED <<clock, link, timer, status, sawNew>>

Redeliver ==
    /\ envelope # "pending" /\ envelope' = "pending"
    /\ UNCHANGED <<clock, link, timer, events, status, sawNew, lostLate>>

Merge(s) ==
    /\ s \in events
    /\ status' = IF s > status \/ Fault = "lastArrival" THEN s ELSE status
    /\ sawNew' = (sawNew \/ s = 3)
    /\ UNCHANGED <<clock, link, timer, envelope, events, lostLate>>

Next ==
    \/ Tick \/ Reconnect \/ DropAgain \/ Online \/ Cancel \/ Fire \/ Redeliver \/ Degrade
    \/ \E result \in {"ok", "lostBefore", "lostAfter"} : Schedule(result)
    \/ \E source \in {"timer", "envelope"}, readable \in BOOLEAN : Decide(source, readable)
    \/ \E s \in events : Merge(s)
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ clock \in 0..2 /\ link \in {"absent", "inTime", "late", "gone"}
    /\ timer \in {"none", "pending", "fired", "canceled"}
    /\ envelope \in {"pending", "fallback", "acked", "checked"}
    /\ events \subseteq {2, 3} /\ status \in 1..3 /\ sawNew \in BOOLEAN /\ lostLate \in BOOLEAN
DisconnectCommitted == envelope = "acked" => (timer # "none" \/ 2 \in events)
UseFireTime == ~lostLate
EpochWins == sawNew => status = 3
==============================================================================
