----------------------- MODULE NotificationIntake -------------------------
\* notify §6.2、6.9、7.2、7.5，services/notify/internal/data/{intake,inbox}.go、
\* services/notify/internal/biz/{deliver,personal}.go。
\* 同一业务 ID 的原始和摘要不匹配两条消息，单一站内信目标。省略多目标和人工修复。
\* 接管确认必须有持久记录，业务身份只归属原意图，已读或删除不能被重投重置。
EXTENDS Naturals
CONSTANTS CheckSource, KeepIdentity
Messages == {"original", "mismatch"}
VARIABLES staged, work, acked, isolated, owner, inbox, deliveries, checked
durable == <<staged, work, acked, isolated, owner, inbox, deliveries>>
vars == <<durable, checked>>

Init ==
    /\ staged = {} /\ work = {} /\ acked = {} /\ isolated = {}
    /\ owner = "" /\ inbox = "empty" /\ deliveries = 0 /\ checked = ""

Consume(m) ==
    /\ staged' = staged \cup {m}
    /\ work' = IF m \in staged THEN work ELSE work \cup {m}
    /\ UNCHANGED <<acked, isolated, owner, inbox, deliveries, checked>>
Ack(m) ==
    /\ m \in staged /\ acked' = acked \cup {m}
    /\ UNCHANGED <<staged, work, isolated, owner, inbox, deliveries, checked>>

Check(m) ==
    /\ m \in work /\ checked' = m /\ UNCHANGED durable
Crash == checked # "" /\ checked' = "" /\ UNCHANGED durable
Bind ==
    /\ checked \in work
    /\ IF CheckSource /\ checked # "original"
          THEN /\ isolated' = isolated \cup {checked} /\ UNCHANGED owner
          ELSE /\ owner' = IF owner = "" THEN checked ELSE owner
               /\ UNCHANGED isolated
    /\ work' = work \ {checked} /\ checked' = ""
    /\ UNCHANGED <<staged, acked, inbox, deliveries>>

\* 入箱事务与工作确认之间可退出。旧工作按 dispatch_id 重试，删除不释放唯一键。
Deliver ==
    /\ owner # ""
    /\ (inbox = "empty" \/ (~KeepIdentity /\ inbox = "deleted"))
    /\ deliveries' = deliveries + 1 /\ inbox' = "unread"
    /\ UNCHANGED <<owner, staged, acked, work, isolated, checked>>
Change ==
    /\ \/ /\ inbox = "unread" /\ inbox' = "read"
       \/ /\ inbox \in {"unread", "read"} /\ inbox' \in {"deleted", "expired"}
    /\ UNCHANGED <<owner, staged, acked, work, isolated, checked, deliveries>>

Next == (\E m \in Messages : Consume(m) \/ Ack(m) \/ Check(m))
        \/ Crash \/ Bind \/ Deliver \/ Change
Spec == Init /\ [][Next]_vars
VerifiedIdentity ==
    /\ owner \in {"", "original"}
    /\ acked \subseteq (work \cup isolated \cup {owner})
SingleInbox == deliveries <= 1
=============================================================================
