------------------------------ MODULE Lanes ------------------------------
\* docs/design/ci-cache.md 集成测试的调度与覆盖率，scripts/integration.py。
\* 展开 Integration.tla 中合并为一步的模块执行。四个模块、两条通道，最后一个须独占，
\* 模块各自成功或失败，调度进程可在任意时刻退出，由仍在运行的 Go 命令持锁。
\* 省略源码核对、输出、用户中断和永久挂起的工具。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
Modules == 1..4
Alone == 4
Lanes == 2
VARIABLES mod, driver, locked, published
vars == <<mod, driver, locked, published>>

In(s) == {m \in Modules : mod[m] = s}
Init == /\ mod = [m \in Modules |-> "wait"] /\ driver = "run"
        /\ locked = TRUE /\ published = FALSE

Start(m) ==
    /\ driver = "run" /\ mod[m] = "wait"
    /\ Fault = "lanes" \/ Cardinality(In("run")) < Lanes
    /\ Fault = "failed" \/ In("fail") = {}
    \* 需要独占的模块等其余模块全部结束后才开始。
    /\ m = Alone /\ Fault # "mixed" => In("wait") = {Alone} /\ In("run") = {}
    /\ mod' = [mod EXCEPT ![m] = "run"]
    /\ UNCHANGED <<driver, locked, published>>

\* 调度进程已退出时，最后一个 Go 命令结束才释放锁。
Exit(m) ==
    /\ mod[m] = "run"
    /\ \E s \in {"ok", "fail"} : mod' = [mod EXCEPT ![m] = s]
    /\ locked' = (locked /\ ~(driver = "dead" /\ In("run") = {m}))
    /\ UNCHANGED <<driver, published>>

\* 失败后不再开始新模块，等已开始的模块全部结束再返回。
Return ==
    /\ driver = "run"
    /\ In("run") = {} \/ (Fault = "early" /\ In("fail") # {})
    /\ In("wait") = {} \/ (In("fail") # {} /\ Fault # "stuck")
    /\ driver' = "done" /\ locked' = FALSE
    /\ published' = (In("fail") = {} \/ Fault = "partial")
    /\ UNCHANGED mod

Die == /\ driver = "run" /\ driver' = "dead"
       /\ locked' = (In("run") # {} /\ Fault # "orphan")
       /\ UNCHANGED <<mod, published>>

Step == (\E m \in Modules : Start(m) \/ Exit(m)) \/ Return
Spec == Init /\ [][Step \/ Die]_vars /\ WF_vars(Step)
Bounded == Cardinality(In("run")) <= Lanes
Exclusive == mod[Alone] = "run" => In("run") = {Alone}
Held == In("run") # {} => locked
Complete == published => In("ok") = Modules
\* 每次开始新模块时，已经结束的模块都没有失败。
FailFast == [][\A m \in Modules :
                 (mod[m] = "wait" /\ mod'[m] = "run") => In("fail") = {}]_vars
Finished == <>(In("run") = {} /\ ~locked /\ driver # "run")
=============================================================================
