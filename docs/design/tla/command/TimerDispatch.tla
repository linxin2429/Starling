----------------------------- MODULE TimerDispatch -----------------------------
\* scheduler §5.2–5.3、§6.3–6.5，data-plane §8.2。
\* services/scheduler/internal/biz/{decide,register,dispatch}.go。
\* 检查版本水位、补投递与条件标记。一个身份，省略 24 h 后的清理、配额和近端索引。
EXTENDS Integers

CONSTANT Fault
Workers == {1, 2}
Versions == {1, 2}
Ids == 1..2
VARIABLES state, version, id, due, owner, page, durable, outbox,
          canceled, owed, replaced, matured
vars == <<state, version, id, due, owner, page, durable, outbox,
          canceled, owed, replaced, matured>>

Init ==
    /\ state = "empty" /\ version = 0 /\ id = 0 /\ due = FALSE
    /\ owner = 1 /\ page = [p \in Workers |-> 0]
    /\ durable = {} /\ outbox = {}
    /\ canceled = 0 /\ owed = {} /\ replaced = {} /\ matured = {}

\* owed 独立记录按契约必须补投的 ID，outbox 只记录实际写入的意图。
Preserve(needed) ==
    /\ owed' = IF needed THEN owed \cup {id} ELSE owed
    /\ outbox' = IF needed /\ Fault # "noOutbox" THEN outbox \cup {id} ELSE outbox
    /\ UNCHANGED <<owner, page, durable, matured>>

\* 只计会写入的登记。低版本被拒，同版再登记沿用原 ID 或被拒，状态都不变。
\* sameVersion 是 ADR-0083 之前的行为，同版本不同内容也创建新 ID。
Register(v) ==
    /\ id < 2
    /\ v > version \/ (Fault = "sameVersion" /\ v = version /\ state = "pending")
    /\ Preserve(state = "pending" /\ due /\ v > version)
    /\ replaced' = IF state = "pending" /\ (v = version \/ ~due)
                   THEN replaced \cup {id} ELSE replaced
    /\ version' = v /\ id' = id + 1 /\ state' = "pending" /\ due' = FALSE
    /\ UNCHANGED canceled

\* 无版本取消在有记录时等价于传当前版本，在无记录时不写入。
Cancel(v) ==
    /\ v >= version
    /\ v > version \/ state = "pending"
    /\ Preserve(state = "pending" /\ due)
    /\ canceled' = v
    /\ IF state = "empty" /\ Fault = "noWatermark"
       THEN UNCHANGED <<state, version>>
       ELSE /\ version' = v
            /\ state' = IF state = "fired" THEN state ELSE "canceled"
    /\ due' = FALSE
    /\ UNCHANGED <<id, replaced>>

Expire ==
    /\ state = "pending" /\ ~due /\ due' = TRUE
    /\ matured' = matured \cup {id}
    /\ UNCHANGED <<state, version, id, owner, page, durable, outbox, canceled, owed, replaced>>

\* 页内正数是校验租约后准备发布的 ID，负数是已获 PubAck、尚未标记的 ID。
Read(p) ==
    /\ p = owner /\ state = "pending" /\ due /\ page[p] = 0
    /\ page' = [page EXCEPT ![p] = id]
    /\ UNCHANGED <<state, version, id, due, owner, durable, outbox, canceled, owed, replaced, matured>>

Publish(p) ==
    /\ page[p] > 0
    /\ durable' = durable \cup {page[p]}
    /\ page' = [page EXCEPT ![p] = -page[p]]
    /\ UNCHANGED <<state, version, id, due, owner, outbox, canceled, owed, replaced, matured>>

Mark(p) ==
    /\ page[p] < 0
    /\ IF state = "pending" /\ (id = -page[p] \/ Fault = "noMatch")
       THEN /\ state' = "fired" /\ due' = FALSE
       ELSE UNCHANGED <<state, due>>
    /\ page' = [page EXCEPT ![p] = 0]
    /\ UNCHANGED <<version, id, owner, durable, outbox, canceled, owed, replaced, matured>>

\* 页丢失可发生在持久化之前或之后，PG 和 TIMERS 都保留。换主不撤回已校验的页。
Discard(p) ==
    /\ page[p] # 0 /\ page' = [page EXCEPT ![p] = 0]
    /\ UNCHANGED <<state, version, id, due, owner, durable, outbox, canceled, owed, replaced, matured>>

Takeover ==
    /\ owner' = 3 - owner
    /\ UNCHANGED <<state, version, id, due, page, durable, outbox, canceled, owed, replaced, matured>>

Relay(i) ==
    /\ i \in outbox
    /\ durable' = durable \cup {i}
    /\ outbox' = outbox \ {i}
    /\ UNCHANGED <<state, version, id, due, owner, page, canceled, owed, replaced, matured>>

\* 受限对照只改变调用方的时机。到期前仍可登记原版本，取消和升版在到期前后均可发生。
Steps(earlyOnly) ==
    \/ \E v \in Versions :
           \/ (~earlyOnly \/ ~due \/ v # version) /\ Register(v)
           \/ Cancel(v)
    \/ Expire \/ Takeover
    \/ \E p \in Workers : Read(p) \/ Publish(p) \/ Mark(p) \/ Discard(p)
    \/ \E i \in Ids : Relay(i)
Next == Steps(FALSE)
Spec == Init /\ [][Next]_vars
BeforeDueSpec == Init /\ [][Steps(TRUE)]_vars

TypeOK ==
    /\ state \in {"empty", "pending", "fired", "canceled"}
    /\ version \in 0..2 /\ id \in 0..2 /\ due \in BOOLEAN
    /\ owner \in Workers /\ page \in [Workers -> (-2)..2]
    /\ durable \subseteq Ids /\ outbox \subseteq Ids
    /\ canceled \in 0..2 /\ owed \subseteq Ids /\ replaced \subseteq Ids /\ matured \subseteq Ids

NoRevival == state = "pending" => version > canceled
DueRetained == owed \subseteq durable \cup outbox
AckMatches == state = "fired" => id \in durable

\* 同版替换或到期前升版的旧 ID 不发布。
OnlyReplacementFires == replaced \intersect durable = {}

\* scheduler §2 G1 按已返回的 fire_id 验收。可恢复的投递依据不包括可能丢失的内存页。
MaturedRetained == matured \subseteq durable \cup outbox \cup (IF state = "pending" THEN {id} ELSE {})
================================================================================
