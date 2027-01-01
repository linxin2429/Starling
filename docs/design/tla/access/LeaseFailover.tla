--------------------------- MODULE LeaseFailover ---------------------------
\* connector §6.10、§8.2，data-plane §5.3。实现见
\* services/connector/internal/data/registry/{lease.go,lua/renew.lua,lua/tombstone.lua}
\* 与 services/connector/internal/biz/reaper/reaper.go。
\* 一个节点、一位回收者，租约分片一主一从。复制可任意推迟，换主由从库接任，
\* 没有复制的写入丢失。发离线事件与清理会话合为一步。
\* 省略在途登记（见 NodeLease）、多批清理、主从同时丢失数据和换主前后的时钟差。
EXTENDS Naturals
CONSTANT Fault
VARIABLES now, primary, replica, known, sent, up, stage, offline, early
vars == <<now, primary, replica, known, sent, up, stage, offline, early>>

\* 时间只保留先后关系，分别代表 15 秒租约、12 小时续租限制和 24 小时墓碑。租约占两步，应答一直丢失时可以超过期限而键仍在。
TTL == 2
MaxAge == 3
Retention == 6
Horizon == 11

Value(k) == IF k.exp > now THEN k.v ELSE "none"
Lease(t) == [v |-> "live", exp |-> t + TTL]

\* 首次签发已经确认。known 是节点最后确认的签发时刻，sent 是在途续约携带的值。
Init ==
    /\ now = 1 /\ primary = Lease(1) /\ replica = Lease(1)
    /\ known = 1 /\ sent = 0 /\ up = TRUE
    /\ stage = "watch" /\ offline = FALSE /\ early = FALSE

Tick ==
    /\ now < Horizon /\ now' = now + 1
    /\ UNCHANGED <<primary, replica, known, sent, up, stage, offline, early>>

Replicate ==
    /\ replica # primary /\ replica' = primary
    /\ UNCHANGED <<now, primary, known, sent, up, stage, offline, early>>

\* 换主使等待中的确认断开，回收者不知道墓碑是否保留，下一轮重新立碑。
Failover ==
    /\ replica # primary /\ primary' = replica
    /\ stage' = IF stage = "marked" THEN "watch" ELSE stage
    /\ UNCHANGED <<now, replica, known, sent, up, offline, early>>

\* 节点可以停顿任意久后再发送。请求发出后也可以任意晚执行，即使进程已退出。
Send ==
    /\ up /\ sent = 0 /\ sent' = known
    /\ UNCHANGED <<now, primary, replica, known, up, stage, offline, early>>

Refused ==
    \/ Value(primary) = "tomb"
    \/ Fault = "lifetime" /\ now - 1 >= MaxAge
    \/ Fault = "elapsed" /\ now - sent >= MaxAge
    \/ /\ Fault \notin {"lifetime", "age"}
       /\ Value(primary) = "none" /\ now - sent >= MaxAge

\* 应答可能丢失。丢失时签发已经生效，节点仍只记得上一次确认的时刻。
\* 时间有上界，只允许在上界之前到期的签发，否则最后一次签发永远不会过期。
Renew ==
    /\ sent > 0 /\ now + TTL <= Horizon /\ sent' = 0
    /\ IF Refused
          THEN /\ up' \in {up, FALSE} /\ UNCHANGED <<primary, known>>
               /\ early' = (early \/ Value(primary) = "live"
                                  \/ (Value(primary) = "none" /\ now - sent < MaxAge))
          ELSE /\ primary' = Lease(now) /\ UNCHANGED <<up, early>>
               /\ known' \in IF up THEN {known, now} ELSE {known}
    /\ UNCHANGED <<now, replica, stage, offline>>

Exit ==
    /\ up /\ up' = FALSE
    /\ UNCHANGED <<now, primary, replica, known, sent, stage, offline, early>>

\* 脚本原子复核租约并写入墓碑。已有墓碑时照常重写，交给确认步骤核对。
Mark ==
    /\ stage = "watch" /\ Value(primary) # "live"
    /\ Fault = "abandon" => Value(primary) = "none"
    /\ IF Fault = "existing" /\ Value(primary) = "tomb"
          THEN stage' = "confirmed" /\ UNCHANGED primary
          ELSE stage' = "marked" /\ primary' = [v |-> "tomb", exp |-> now + Retention]
    /\ UNCHANGED <<now, replica, known, sent, up, offline, early>>

Confirm ==
    /\ stage = "marked" /\ (replica = primary \/ Fault = "unconfirmed")
    /\ stage' = "confirmed"
    /\ UNCHANGED <<now, primary, replica, known, sent, up, offline, early>>

\* 等待超时、结果未知或回收者换人，都从立碑重新开始。
Retry ==
    /\ stage \in {"marked", "confirmed"} /\ stage' = "watch"
    /\ UNCHANGED <<now, primary, replica, known, sent, up, offline, early>>

Sweep ==
    /\ stage = "confirmed" /\ stage' = "done" /\ offline' = TRUE
    /\ UNCHANGED <<now, primary, replica, known, sent, up, early>>

Next == Tick \/ Replicate \/ Failover \/ Send \/ Renew \/ Exit
        \/ Mark \/ Confirm \/ Retry \/ Sweep
\* 换主与重试可以反复发生，复制和确认只要反复具备条件就终将完成一次。
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Mark)
        /\ SF_vars(Replicate) /\ SF_vars(Confirm) /\ SF_vars(Sweep)

TypeOK ==
    /\ now \in 1..Horizon /\ known \in 1..Horizon /\ sent \in 0..Horizon
    /\ up \in BOOLEAN /\ offline \in BOOLEAN /\ early \in BOOLEAN
    /\ stage \in {"watch", "marked", "confirmed", "done"}
\* 离线事件发出后，实例不得再持有租约。
NoRevival == offline => Value(primary) # "live"
\* 租约仍在，或上次确认的签发还在限制之内且没有墓碑时，不能拒绝续租。
RenewalKept == ~early
\* 节点退出后，只要复制恢复，会话终将回收。
Reclaimed == []<>up \/ <>offline
=============================================================================
