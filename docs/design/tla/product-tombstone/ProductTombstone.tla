------------------------- MODULE ProductTombstone -------------------------
(***************************************************************************)
(* 建设备与写产品墓碑的加锁顺序。                                          *)
(* 设计：docs/design/device.md 的加锁顺序，缺陷背景：docs/0263。           *)
(* 实现：services/device/internal/data/product_state.go 的 queueProduct。  *)
(*                                                                         *)
(* 抽象：建设备取共享锁，可以不断有新请求到来。写墓碑取独占锁，只执行      *)
(* 一次。只描述一个产品，不描述锁超时、事务回滚和其他表上的锁。            *)
(***************************************************************************)
EXTENDS Sequences, FiniteSets

CONSTANTS
    Creators,   \* 并发的建设备请求，每个结束后可以再次发起
    Queued,     \* 其中先取排队锁的请求。现行实现为全部，0263 之前为空集
    RowLock,    \* 是否保留产品状态行上的行锁
    Writer      \* 写墓碑的事务

ASSUME Queued \subseteq Creators /\ RowLock \in BOOLEAN /\ Writer \notin Creators

Procs == Creators \cup {Writer}

VARIABLES
    pc,         \* 每个事务所处的步骤
    queue,      \* 排队锁的等待队列，PostgreSQL 按到达顺序授予
    advisory,   \* 持有排队锁的事务
    row,        \* 持有产品状态行锁的事务，新的共享请求不会排在独占请求之后
    tombstone,  \* 墓碑是否已写入
    seen        \* 建设备取得行锁时是否读到墓碑

vars == <<pc, queue, advisory, row, tombstone, seen>>

\* 写墓碑要求没有其他持有者，建设备只与写墓碑冲突
Compatible(p, holders) == IF p = Writer THEN holders = {} ELSE Writer \notin holders

Init ==
    /\ pc = [p \in Procs |-> "idle"]
    /\ queue = <<>>
    /\ advisory = {}
    /\ row = {}
    /\ tombstone = FALSE
    /\ seen = [c \in Creators |-> FALSE]

Begin(p) ==
    /\ pc[p] = "idle"
    /\ IF p \in Queued \cup {Writer}
         THEN /\ pc' = [pc EXCEPT ![p] = "queued"]
              /\ queue' = Append(queue, p)
         ELSE /\ pc' = [pc EXCEPT ![p] = "rowWait"]
              /\ UNCHANGED queue
    /\ UNCHANGED <<advisory, row, tombstone, seen>>

GrantAdvisory(p) ==
    /\ pc[p] = "queued"
    /\ p = Head(queue)
    /\ Compatible(p, advisory)
    /\ queue' = Tail(queue)
    /\ advisory' = advisory \cup {p}
    /\ pc' = [pc EXCEPT ![p] = "rowWait"]
    /\ UNCHANGED <<row, tombstone, seen>>

GrantRow(p) ==
    /\ pc[p] = "rowWait"
    /\ RowLock => Compatible(p, row)
    /\ row' = row \cup {p}
    /\ pc' = [pc EXCEPT ![p] = "locked"]
    /\ seen' = IF p = Writer THEN seen ELSE [seen EXCEPT ![p] = tombstone]
    /\ UNCHANGED <<queue, advisory, tombstone>>

Commit(p) ==
    /\ pc[p] = "locked"
    /\ row' = row \ {p}
    /\ advisory' = advisory \ {p}
    /\ tombstone' = (tombstone \/ p = Writer)
    /\ pc' = [pc EXCEPT ![p] = IF p = Writer THEN "done" ELSE "idle"]
    /\ UNCHANGED <<queue, seen>>

Next == \E p \in Procs : Begin(p) \/ GrantAdvisory(p) \/ GrantRow(p) \/ Commit(p)

\* 已经开始的事务会继续执行。是否发起新的建设备请求不作假设
Fairness ==
    \A p \in Procs :
        WF_vars(GrantAdvisory(p)) /\ WF_vars(GrantRow(p)) /\ WF_vars(Commit(p))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
TypeOK ==
    /\ pc \in [Procs -> {"idle", "queued", "rowWait", "locked", "done"}]
    /\ advisory \subseteq Procs
    /\ row \subseteq Procs
    /\ tombstone \in BOOLEAN
    /\ seen \in [Creators -> BOOLEAN]

\* 没有读到墓碑的建设备事务提交之前，墓碑不会写入
NoCreateAfterTombstone ==
    \A c \in Creators : (pc[c] = "locked" /\ ~seen[c]) => ~tombstone

\* 写墓碑开始等待后，无论之后有多少建设备请求，最终都能完成
TombstoneCompletes == (pc[Writer] = "queued") ~> tombstone
===========================================================================
