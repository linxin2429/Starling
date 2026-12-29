--------------------------- MODULE ToolCache ---------------------------
\* docs/design/ci-cache.md 工具安装，对应 scripts/install-go-tools.sh 和 install-deploy-lint.sh。
\* 两个工作树构建同名不同版本的工具。仅描述一次安装，省略摘要碰撞和构建器内部行为。
CONSTANT Fault
Workers == {"a", "b"}
VARIABLES candidate, digest, local, phase
vars == <<candidate, digest, local, phase>>

Init ==
    /\ candidate = "none"
    /\ digest = "none"
    /\ local = [p \in Workers |-> "none"]
    /\ phase = [p \in Workers |-> "start"]

\* 文件损坏可保留文件头中的 Go 构建标识。
Damage ==
    /\ candidate \in Workers
    /\ candidate' = "damaged"
    /\ UNCHANGED <<digest, local, phase>>

Step(p) ==
    CASE phase[p] = "start" ->
        /\ local' = [local EXCEPT ![p] = candidate]
        /\ phase' = [phase EXCEPT ![p] = "verify"]
        /\ UNCHANGED <<candidate, digest>>
    [] phase[p] = "verify" ->
        /\ Fault # "wait"
        /\ LET intact == local[p] \in Workers /\ local[p] = digest
               hit == (intact /\ (local[p] = p \/ Fault = "skipBuild"))
                      \/ (Fault = "skipDigest" /\ local[p] = "damaged")
           IN /\ local' = [local EXCEPT ![p] = IF hit THEN local[p] ELSE p]
              /\ phase' = [phase EXCEPT ![p] = IF hit THEN "install" ELSE "publish"]
        /\ UNCHANGED <<candidate, digest>>
    [] phase[p] = "publish" ->
        /\ candidate' = local[p]
        /\ phase' = [phase EXCEPT ![p] = "record"]
        /\ UNCHANGED <<digest, local>>
    [] phase[p] = "record" ->
        /\ digest' = local[p]
        /\ phase' = [phase EXCEPT ![p] = "install"]
        /\ UNCHANGED <<candidate, local>>
    [] phase[p] = "install" ->
        /\ local' = [local EXCEPT ![p] = IF Fault = "reopen" THEN candidate ELSE local[p]]
        /\ phase' = [phase EXCEPT ![p] = "done"]
        /\ UNCHANGED <<candidate, digest>>
    [] OTHER -> FALSE

\* 写入中断、提交失败或进程退出都保留此前已发布的文件。
Fail(p) ==
    /\ phase[p] \notin {"done", "failed"}
    /\ phase' = [phase EXCEPT ![p] = "failed"]
    /\ UNCHANGED <<candidate, digest, local>>

Next == Damage \/ (\E p \in Workers : Step(p) \/ Fail(p))
Spec == Init /\ [][Next]_vars /\ (\A p \in Workers : WF_vars(Step(p)))
CorrectTool == \A p \in Workers : phase[p] = "done" => local[p] = p
Finished == <>(\A p \in Workers : phase[p] \in {"done", "failed"})
=========================================================================
