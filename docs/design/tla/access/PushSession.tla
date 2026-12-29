----------------------------- MODULE PushSession -----------------------------
\* push §6.1、§6.6–6.7、§7、ADR-0045，services/push/internal/biz/
\* {authentication,revocation,tenant}.go。一个副本两条同身份连接。
\* 事件处理完后命中会话不得推送，订阅未确认不能激活。
\* 只讨论广播已到本副本且记录未被淘汰的窗口，不计实际延迟。
EXTENDS Naturals
CONSTANTS Recheck, RequireSub, HandleNotice
Clients == 1..2
VARIABLES phase, sub, notice
vars == <<phase, sub, notice>>
Members == {i \in Clients : phase[i] \in {"listed", "ready", "active"}}

Init ==
    /\ phase = [i \in Clients |-> "fresh"]
    /\ sub = "none" /\ notice = "none"

Advance(i, s) ==
    /\ phase' = [phase EXCEPT ![i] = s]
    /\ UNCHANGED <<sub, notice>>

Start(i) ==
    /\ phase[i] = "fresh" /\ notice = "none"
    /\ Advance(i, "verified")

List(i) ==
    /\ phase[i] = "verified"
    /\ phase' = [phase EXCEPT ![i] = "listed"]
    /\ sub' = IF sub = "linger" THEN "subscribed" ELSE sub
    /\ UNCHANGED notice

Check(i) ==
    /\ phase[i] = "listed"
    /\ (~Recheck \/ notice = "none")
    /\ Advance(i, "ready")

Activate(i) ==
    /\ phase[i] = "ready" /\ (~RequireSub \/ sub = "subscribed")
    /\ Advance(i, "active")

Subscription ==
    /\ UNCHANGED <<phase, notice>>
    /\ \/ sub = "none" /\ Members # {} /\ sub' = "waiting"
       \/ sub = "waiting" /\ sub' \in {"none", "subscribed"}
       \/ sub = "subscribed" /\ Members = {} /\ sub' = "linger"
       \/ sub = "linger" /\ Members = {} /\ sub' = "none"

\* 先更新副本内存，再遍历已登记会话。遍历完成前仍可能有在途帧。
Record ==
    /\ notice = "none" /\ notice' = "recorded"
    /\ UNCHANGED <<phase, sub>>

Notify ==
    /\ notice = "recorded" /\ HandleNotice
    /\ phase' = [i \in Clients |-> IF i \in Members THEN "closed" ELSE phase[i]]
    /\ notice' = "applied"
    /\ UNCHANGED sub

Exit ==
    /\ phase' = [i \in Clients |-> "closed"]
    /\ sub' = "none" /\ notice' = "none"

Next ==
    \/ Subscription \/ Record \/ Notify \/ Exit
    \/ \E i \in Clients : Start(i) \/ List(i) \/ Check(i) \/ Activate(i) \/ Advance(i, "closed")

Spec == Init /\ [][Next]_vars /\ WF_vars(Notify)
RevokedInactive == notice = "applied" => (\A i \in Clients : phase[i] # "active")
SubscriptionFirst == \A i \in Clients : phase[i] = "active" => sub = "subscribed"
NoticeProcessed == (notice = "recorded") ~> (notice # "recorded")
=============================================================================
