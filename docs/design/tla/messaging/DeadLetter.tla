----------------------------- MODULE DeadLetter -----------------------------
\* MQ-49、50、58，pkg/mq/consumer.go 的 deadLetter、onAdvisory。
\* 仅在死信持久化后 Term。已开始的处理最终结束。单次补转能否保证死信存在另验。
\* 一个启用 DLQ 的 durable 最后一次投递。省略消息头和服务端重复窗口。
CONSTANTS EarlyTerm, Hang
VARIABLES pc, saved
vars == <<pc, saved>>
Init == pc = "last" /\ saved = FALSE

Try ==
    /\ pc = "last"
    /\ \/ /\ pc' = "puback" /\ saved' = TRUE
       \/ /\ pc' = "exhausted" /\ saved' \in BOOLEAN
       \/ /\ EarlyTerm /\ pc' = "term" /\ UNCHANGED saved
Settle ==
    /\ pc = "puback"
    /\ pc' \in {"term", "exhausted"}
    /\ UNCHANGED saved
\* 临时订阅不保存消息，收到通告也可能取原文失败。
Advise ==
    /\ pc = "exhausted"
    /\ pc' \in {"observed", "missed"}
    /\ UNCHANGED saved
Forward ==
    /\ pc = "observed" /\ ~Hang
    /\ \/ /\ pc' = "forwarded" /\ saved' = TRUE
       \/ /\ pc' = "failed" /\ UNCHANGED saved
Next == Try \/ Settle \/ Advise \/ Forward
Fairness == WF_vars(Try) /\ WF_vars(Settle) /\ WF_vars(Advise) /\ WF_vars(Forward)
Spec == Init /\ [][Next]_vars /\ Fairness
\* 对照场景仍允许最后一投失败，限定这一次通告被接收且取回、补转服务正常。
BackupStep == Next /\ (pc = "exhausted" => pc' = "observed")
                   /\ (pc = "observed" => pc' = "forwarded")
WithBackup == Init /\ [][BackupStep]_vars /\ Fairness
TermAfterStore == pc = "term" => saved
Settled == <> (pc \in {"term", "missed", "forwarded", "failed"})
AlwaysArchived == <>saved
=============================================================================
