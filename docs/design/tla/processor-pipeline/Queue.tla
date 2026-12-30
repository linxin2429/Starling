------------------------------- MODULE Queue -------------------------------
\* processor §6.12，pkg/mq/ingest/atomic.go。两个不同消费调用，其中一个可先到期。
\* 新计划从等待、取得名额到发送头和提交。发送前的门检查是本地放行点，
\* 放行后才发生的断连结果归 Selection 处理。省略序列化、分片与真实时间。
EXTENDS Naturals
CONSTANTS Gate, Separate
VARIABLES phase, online, expired, bad
vars == <<phase, online, expired, bad>>
Init == phase = "wait" /\ online = TRUE /\ expired = FALSE /\ bad = FALSE
Disconnect == online /\ online' = FALSE /\ UNCHANGED <<phase, expired, bad>>
Expire == ~expired /\ expired' = TRUE /\ UNCHANGED <<phase, online, bad>>
Progress ==
    /\ phase # "done"
    /\ LET send == phase \in {"first","last"} /\ (online \/ ~Gate)
           stop == (expired /\ Separate) \/ (~online /\ Gate)
       IN /\ phase' = IF stop THEN "done" ELSE CASE phase = "wait" -> "first"
                               [] phase = "first" -> "last" [] OTHER -> "done"
          /\ bad' = (bad \/ (~stop /\ send /\ ~online))
    /\ UNCHANGED <<online,expired>>
\* 另一消费批的持有人允许一直停顿，不应承担本批到期退出的责任。
Local == Progress /\ (Separate \/ ~expired)
Spec == Init /\ [][Disconnect \/ Expire \/ Progress]_vars /\ WF_vars(Local)
NoStaleSend == ~bad
Bounded == expired ~> (phase = "done")
=============================================================================
