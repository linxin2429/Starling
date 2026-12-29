-------------------------- MODULE InterestCutover --------------------------
\* jetstream §2、P3 契约 §6.2、§11、运行设计 §6.2～6.3。
\* apps/iotctl/internal/natsinit、deploy/compose/wait-data-consumers.sh。
\* 放流须完成所有读者变更；应答不等于保留，消费前丢失也必须可见。
\* 一个分区的一条 RAW，两个匹配者；窗口内重发同一 ID。忽略容量与 MaxAge。
CONSTANTS PartialReady, LoseDurable
VARIABLES upgraded, active, lost, sent, pending, done, frozen
vars == <<upgraded, active, lost, sent, pending, done, frozen>>
Readers == {"writer", "rule"}
Init ==
    /\ upgraded = {} /\ active = FALSE /\ lost = {}
    /\ sent = FALSE /\ pending = {} /\ done = {} /\ frozen = FALSE

\* 先封流；更新原 durable 过滤器、建 rule durable 可以分步失败后按实际状态重试。
Install(r) ==
    /\ ~active /\ r \notin upgraded
    /\ upgraded' = upgraded \cup {r}
    /\ UNCHANGED <<active, lost, sent, pending, done, frozen>>
Enable ==
    /\ ~active
    /\ (upgraded = Readers \/ PartialReady)
    /\ active' = TRUE
    /\ UNCHANGED <<upgraded, lost, sent, pending, done, frozen>>
Publish ==
    /\ active /\ ~frozen /\ ~sent
    /\ sent' = TRUE /\ pending' = upgraded \ lost
    /\ UNCHANGED <<upgraded, active, lost, done, frozen>>
\* 重试在去重窗口内只返回原序号，对应停顿步。读者 Pod 退出不删除 durable。
Ack(r) ==
    /\ r \in pending
    /\ pending' = pending \ {r} /\ done' = done \cup {r}
    /\ UNCHANGED <<upgraded, active, lost, sent, frozen>>
Lose(r) ==
    /\ LoseDurable /\ active /\ lost = {} /\ r \in upgraded
    /\ lost' = {r} /\ pending' = pending \ {r}
    /\ UNCHANGED <<upgraded, active, sent, done, frozen>>
Detect ==
    /\ lost # {} /\ ~frozen
    /\ frozen' = TRUE
    /\ UNCHANGED <<upgraded, active, lost, sent, pending, done>>
Next == Enable \/ Publish \/ Detect \/ (\E r \in Readers : Install(r) \/ Lose(r) \/ Ack(r))
Spec == Init /\ [][Next]_vars
AllReadersReady == active => upgraded = Readers
NoSilentLoss == sent => (pending # {} \/ done = Readers)
=============================================================================
