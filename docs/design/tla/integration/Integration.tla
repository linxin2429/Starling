--------------------------- MODULE Integration ---------------------------
\* docs/design/ci-cache.md 集成测试的调度与覆盖率，scripts/integration.py。
\* 模块执行合并为一步。任务只有一轮，不假设外部工具在固定时间内返回。
CONSTANT Fault
Jobs == {"all", "oneOfOne", "part"}
Full == {"all", "oneOfOne"}
Tree(p) == IF p = "oneOfOne" THEN 2 ELSE 1
VARIABLE phase
Init == phase = [p \in Jobs |-> "start"]
Active(p) == phase[p] \in {"test", "orphan"}
Owns(p) == Active(p) /\ ~(Fault = "early" /\ phase[p] = "orphan")
Move(p, s) == phase' = [phase EXCEPT ![p] = s]

Step(p) ==
    CASE phase[p] = "start" ->
           /\ Fault = "tree" \/ (\A q \in Jobs :
                Tree(q) = Tree(p) => ~(Owns(q) \/ phase[q] = "ready"))
           /\ Move(p, "ready")
      [] phase[p] = "ready" ->
           /\ p \notin Full \/ (Fault = "shard" /\ p = "oneOfOne")
              \/ (\A q \in Full : ~Owns(q))
           /\ Move(p, "test")
      [] phase[p] = "test" ->
           \* 正常完成或失败都关闭锁。调度器单独退出时由仍在运行的命令持有锁。
           Move(p, "done") \/ Move(p, "orphan")
      [] phase[p] = "orphan" -> Fault # "leak" /\ Move(p, "done")
      [] OTHER -> FALSE

Next == \E p \in Jobs : Step(p)
Spec == Init /\ [][Next]_phase /\ WF_phase(Next)
OneFull == ~(Active("all") /\ Active("oneOfOne"))
OneWriter == ~(Active("all") /\ Active("part"))
Finished == <>(\A p \in Jobs : phase[p] = "done")
=============================================================================
