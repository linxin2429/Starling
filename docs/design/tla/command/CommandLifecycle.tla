--------------------------- MODULE CommandLifecycle ---------------------------
\* command §6.3–6.5、§7，data-plane §5.7、§12.1–12.2。
\* services/command/internal/biz/{command,events,finalize}.go。
\* 首个终态不可改写，补记不重复，事件与取消意图随状态提交。扫描可用时到期必终结。
\* 单条人工指令；省略报文字段、同步等待者本地通知及网络下发过程。
EXTENDS Naturals, FiniteSets

CONSTANT Fault
Modes == {"sync", "async", "custom0", "custom1"}
Final == {"succeeded", "failed", "timeout", "expired", "canceled"}
Active == {"created", "queued", "sent", "delivered"}
Evidence == {"written", "delivery", "reply"}
VARIABLES mode, state, terminal, facts, revision, outbox, canceled, foreign, due, ready
vars == <<mode, state, terminal, facts, revision, outbox, canceled, foreign, due, ready>>

Init ==
    /\ mode \in Modes /\ state = "created" /\ terminal = "none"
    /\ facts = {"create"} /\ revision = 1 /\ outbox = {1}
    /\ canceled = FALSE /\ foreign = FALSE /\ due = FALSE /\ ready = TRUE

\* 每次条件更新读取已提交的当前行，回滚是停顿。自定义下行可能在一次事务内发布两个版本。
Commit(target, added, invalid) ==
    LET ends == target \in Final /\ state \notin Final
        events == IF ends THEN added \cup {"end"} ELSE added
    IN  /\ state' = target
        /\ terminal' = IF ends THEN target ELSE terminal
        /\ facts' = facts \cup events
        /\ revision' = revision + Cardinality(events)
        /\ outbox' = IF Fault = "split" THEN outbox ELSE outbox \cup ((revision+1)..revision')
        /\ canceled' = (canceled \/ (ends /\ mode # "sync"))
        /\ foreign' = (foreign \/ invalid)
        /\ UNCHANGED <<mode, due, ready>>

Queue ==
    /\ state = "created" /\ mode # "sync"
    /\ Commit("queued", {"queue"}, FALSE)

Reject ==
    /\ state \in {"created", "queued"}
    /\ Commit("failed", {}, FALSE)

Cancel ==
    /\ state = "queued"
    /\ Commit("canceled", {}, FALSE)

Written ==
    /\ "written" \notin facts
    /\ LET target == IF state \notin {"created", "queued"} THEN state
                     ELSE IF mode = "custom0" THEN "succeeded" ELSE "sent"
       IN Commit(target, {"written"}, FALSE)

\* 设备事件允许重复和乱序，invalid 代表 tenant/device 不符或模拟事件。
Delivery(invalid) ==
    /\ ~invalid \/ Fault = "allowForeign"
    /\ "delivery" \notin facts /\ mode # "custom0"
    /\ LET target == IF state \in Final THEN state
                     ELSE IF mode = "custom1" THEN "succeeded" ELSE "delivered"
       IN Commit(target, {"delivery"}, invalid)

Reply(invalid) ==
    /\ ~invalid \/ Fault = "allowForeign"
    /\ mode \in {"sync", "async"} /\ "reply" \notin facts
    /\ state \in Active \cup {"timeout"}
    /\ \E result \in {"succeeded", "failed"} :
          Commit(IF state = "timeout" /\ Fault # "overwrite" THEN state ELSE result,
                 IF state \in Final THEN {"reply"} ELSE {}, invalid)

\* 到期消息可能丢失，终结扫描独立于定时器。扫描不可用时允许任意长停顿。
Expire ==
    /\ due /\ state \in Active
    /\ Commit(IF mode = "sync" THEN "timeout" ELSE "expired", {}, FALSE)

Sweep == ready /\ Fault # "timerOnly" /\ Expire

Environment ==
    /\ (\/ /\ ~due /\ due' = TRUE /\ UNCHANGED ready
        \/ /\ ready' = ~ready /\ UNCHANGED due)
    /\ UNCHANGED <<mode, state, terminal, facts, revision, outbox, canceled, foreign>>

Next ==
    \/ Queue \/ Reject \/ Cancel \/ Written
    \/ \E invalid \in BOOLEAN : Delivery(invalid) \/ Reply(invalid)
    \/ Expire \/ Sweep \/ Environment
Spec == Init /\ [][Next]_vars /\ WF_vars(Sweep)

TypeOK ==
    /\ mode \in Modes /\ state \in Active \cup Final
    /\ terminal \in Final \cup {"none"}
    /\ facts \subseteq Evidence \cup {"create", "queue", "end"}
    /\ revision \in 1..6 /\ outbox \subseteq 1..6
    /\ canceled \in BOOLEAN /\ foreign \in BOOLEAN /\ ready \in BOOLEAN /\ due \in BOOLEAN

FirstTerminalWins == terminal = "none" \/ state = terminal
LocalFeedback == ~foreign
AtomicHistory ==
    /\ revision = Cardinality(facts)
    /\ outbox = 1..revision
    /\ canceled = (state \in Final /\ mode # "sync")
DeadlineTerminates == (<>[]ready) => (due ~> (state \in Final))
=============================================================================
