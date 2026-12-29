-------------------------- MODULE RowRewrite ---------------------------
\* 设计：p4-iam §5.12，pkg/dekstore 规划的批处理。重写两个共享版本列的字段，
\* 不得覆盖读取之后提交的业务更新。仅比较抽象行内容，不建模算法、密钥或数据。
\* 一个后台执行器和一位并发写者；允许缓存版本滞后，崩溃后重读。
EXTENDS Naturals
CONSTANT Compare
VARIABLES version, row, expected, snapshot, reading, prior, ready
vars == <<version, row, expected, snapshot, reading, prior, ready>>
Fields == {"email", "phone"}
Compared == CASE Compare = "all" -> Fields
              [] Compare = "one" -> {"email"}
              [] OTHER -> {}

Init ==
    /\ version = 1 /\ row = {} /\ expected = {}
    /\ snapshot = {} /\ reading = FALSE /\ prior = {} /\ ready = FALSE

Read ==
    /\ ready /\ version = 1 /\ ~reading /\ snapshot' = row /\ reading' = TRUE
    /\ UNCHANGED <<version, row, expected, prior, ready>>

\* 旧版本写入可能在等待缓存过期前已经启动，过期以后才提交。
Prepare(f) ==
    /\ ~ready /\ prior = {}
    /\ prior' = {f}
    /\ UNCHANGED <<version, row, expected, snapshot, reading, ready>>

\* 同版本的同一字段只取一次更新。每个字段在集合中出现即代表内容已更改。
BusinessWrite(f) ==
    /\ f \notin expected /\ (ready \/ f \in prior)
    /\ version' = IF f \in prior THEN 1 ELSE 2
    /\ row' = row \cup {f} /\ expected' = expected \cup {f}
    /\ prior' = prior \ {f}
    /\ UNCHANGED <<snapshot, reading, ready>>

Expire ==
    /\ ~ready /\ ready' = TRUE
    /\ UNCHANGED <<version, row, expected, snapshot, reading, prior>>

Rewrite ==
    /\ reading /\ version = 1
    /\ (snapshot \cap Compared) = (row \cap Compared)
    /\ row' = snapshot /\ version' = 2 /\ snapshot' = {} /\ reading' = FALSE
    /\ UNCHANGED <<expected, prior, ready>>

Retry ==
    /\ reading /\ snapshot' = {} /\ reading' = FALSE
    /\ UNCHANGED <<version, row, expected, prior, ready>>

Next == Read \/ Expire \/ Rewrite \/ Retry \/ (\E f \in Fields : Prepare(f) \/ BusinessWrite(f))
Spec == Init /\ [][Next]_vars
NoLostUpdate == expected = row
=============================================================================
