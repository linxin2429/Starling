---------------------------- MODULE CommandHistory ----------------------------
\* data §6.3。实现 services/data/internal/service/ingest_decode.go 的 command
\* 与 services/data/internal/biz/query/log.go 的 MergeLogs。
\* 一条指令的多个修订由多个副本写入归档，消息可以重投、乱序和重放。
\* 写请求发出后结果未知，可能在任何时刻落盘，包括发送者超时、退出或失去租约之后。
\* 省略保留期、分库、批量合并，以及与 command 主库的比较。
EXTENDS Naturals, FiniteSets
CONSTANTS
    Writers,     \* data-writer 副本
    Last,        \* 指令产生的修订总数
    PerRevision, \* TRUE 时每个修订写自己的一行，FALSE 为原方案：同一指令只有一行，后写覆盖先写
    Fenced       \* TRUE 为原方案的选主：只有当前 leader 能发出新写，并跳过不大于已存修订的消息
VARIABLES
    issued,   \* command 已经发布的修订数
    leader,   \* 当前 leader，仅 Fenced 时有意义
    inflight, \* 已发出、结果未知的写请求
    rows,     \* 归档中保存的修订
    landed,   \* 曾经落盘的修订
    acked     \* 已确认的消息
vars == <<issued, leader, inflight, rows, landed, acked>>

Revisions == 1..Last
Max(s) == IF s = {} THEN 0 ELSE CHOOSE x \in s : \A y \in s : x >= y

TypeOK ==
    /\ issued \in 0..Last /\ leader \in Writers
    /\ inflight \subseteq (Writers \X Revisions)
    /\ rows \subseteq Revisions /\ landed \subseteq Revisions /\ acked \subseteq Revisions

Init ==
    /\ issued = 0 /\ leader \in Writers
    /\ inflight = {} /\ rows = {} /\ landed = {} /\ acked = {}

Publish ==
    /\ issued < Last /\ issued' = issued + 1
    /\ UNCHANGED <<leader, inflight, rows, landed, acked>>

\* 已确认的修订也可能经死信重放再次写入。
Send(w, r) ==
    /\ r <= issued /\ <<w, r>> \notin inflight
    /\ Fenced => (w = leader /\ r > Max(rows))
    /\ inflight' = inflight \cup {<<w, r>>}
    /\ UNCHANGED <<issued, leader, rows, landed, acked>>

Land(w, r) ==
    /\ <<w, r>> \in inflight
    /\ inflight' = inflight \ {<<w, r>>}
    /\ rows' = IF PerRevision THEN rows \cup {r} ELSE {r}
    /\ landed' = landed \cup {r}
    /\ UNCHANGED <<issued, leader, acked>>

Drop(w, r) ==
    /\ <<w, r>> \in inflight
    /\ inflight' = inflight \ {<<w, r>>}
    /\ UNCHANGED <<issued, leader, rows, landed, acked>>

\* 取得写入成功的结果才确认。原方案还会确认被跳过的旧修订。
Ack(r) ==
    /\ r \in 1..issued /\ r \notin acked
    /\ r \in landed \/ (Fenced /\ r <= Max(rows))
    /\ acked' = acked \cup {r}
    /\ UNCHANGED <<issued, leader, inflight, rows, landed>>

Handoff ==
    /\ Fenced /\ leader' \in Writers \ {leader}
    /\ UNCHANGED <<issued, inflight, rows, landed, acked>>

Next ==
    \/ Publish \/ Handoff
    \/ \E r \in Revisions : Ack(r) \/ \E w \in Writers : Send(w, r) \/ Land(w, r) \/ Drop(w, r)
Spec == Init /\ [][Next]_vars

\* 归档展示的最新修订从不倒退。
MonotoneHistory == Max(rows) = Max(landed)
\* 已确认的修订一定已经反映在归档中。
AckedVisible == \A r \in acked : Max(rows) >= r
=============================================================================
