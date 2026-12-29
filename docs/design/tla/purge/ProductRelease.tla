------------------------- MODULE ProductRelease ------------------------
\* 设计：p4-purge §5.3、7.2、8.4、9.2。对应规划中的 pkg/purge 与
\* services/product/internal/data 的本地用量事务。两个执行器、重开一次。
\* 退还用量应与跨轮标记一起提交，旧执行器不能使用旧 revision 再次提交。
\* 只取一项待清理用量，暂不删除计费源行，不展开 DDL 和对象存储。
EXTENDS Naturals
CONSTANTS PreserveMark, MatchRevision
VARIABLES revision, readAt, marked, count, reopened, waiting
vars == <<revision, readAt, marked, count, reopened, waiting>>
Executors == {1, 2}

Init ==
    /\ revision = 1 /\ readAt = [e \in Executors |-> 0]
    /\ marked = FALSE /\ count = 0 /\ reopened = FALSE /\ waiting = FALSE

Read(e) ==
    /\ ~marked /\ ~waiting /\ readAt[e] = 0
    /\ readAt' = [readAt EXCEPT ![e] = revision]
    /\ UNCHANGED <<revision, marked, count, reopened, waiting>>

\* 选主切换后旧事务可能最后提交。条件更新失败时整个用量事务回滚。
Release(e) ==
    /\ readAt[e] > 0
    /\ MatchRevision => readAt[e] = revision
    /\ readAt' = [readAt EXCEPT ![e] = 0]
    /\ revision' = revision + 1 /\ marked' = TRUE /\ count' = count + 1
    /\ UNCHANGED <<reopened, waiting>>

\* 崩溃只丢内存。超时未提交等价于退出，已提交等价于 Release 后退出。
Crash(e) ==
    /\ readAt[e] > 0
    /\ readAt' = [readAt EXCEPT ![e] = 0]
    /\ UNCHANGED <<revision, marked, count, reopened, waiting>>

\* 编排方回到较早阶段，旧游标清零。用量标记与游标有不同保留要求。
Reset ==
    /\ ~reopened
    /\ revision' = revision + 1 /\ marked' = (PreserveMark /\ marked)
    /\ reopened' = TRUE /\ waiting' = TRUE
    /\ UNCHANGED <<readAt, count>>

Resume ==
    /\ waiting /\ waiting' = FALSE
    /\ revision' = revision + 1
    /\ UNCHANGED <<readAt, marked, count, reopened>>

Next == Reset \/ Resume \/ (\E e \in Executors : Read(e) \/ Release(e) \/ Crash(e))
Spec == Init /\ [][Next]_vars
ReleaseOnce == count <= 1
=============================================================================
