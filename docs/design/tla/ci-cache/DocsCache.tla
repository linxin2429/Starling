--------------------------- MODULE DocsCache ---------------------------
\* 设计见 docs/design/ci-cache.md 校验边界，实现在 scripts/docs-cache.mjs。
\* 只模拟一个条目。内容与环境相同代表该组合能通过，抽象掉工具内部和摘要碰撞。
CONSTANT Fault
Workers == {"older", "newer"}
Keys == {"a", "b"} \X {"a", "b"}
Pass(k) == k[1] = k[2]
VARIABLES input, cache, key, phase, checked
vars == <<input, cache, key, phase, checked>>

Init ==
    /\ input \in Keys
    /\ cache = <<>>
    /\ checked = {}
    /\ key = [p \in Workers |-> input]
    /\ phase = [p \in Workers |-> "start"]

Edit ==
    /\ input' \in Keys \ {input}
    /\ UNCHANGED <<cache, key, phase, checked>>

Hit == IF cache = <<>> THEN FALSE
       ELSE IF Fault = "ignoreTool" THEN input[1] = cache[1] ELSE input = cache

Step(p) ==
    /\ UNCHANGED input
    /\ CASE phase[p] = "start" ->
              /\ key' = [key EXCEPT ![p] = input]
              /\ phase' = [phase EXCEPT ![p] = IF Hit THEN "hit" ELSE "check"]
              /\ UNCHANGED <<cache, checked>>
         [] phase[p] = "check" ->
              /\ Fault # "wait"
              /\ checked' = IF Pass(key[p]) THEN checked \cup {key[p]} ELSE checked
              /\ phase' = [phase EXCEPT ![p] =
                   IF Pass(key[p]) \/ Fault = "saveFailure" THEN "publish" ELSE "done"]
              /\ UNCHANGED <<key, cache>>
         [] phase[p] = "publish" ->
              /\ phase' = [phase EXCEPT ![p] = "done"]
              \* 即使新输入也能通过，尚未真正检查过它就不能命中。
              /\ cache' \in {cache, IF Fault = "relabel" /\ Pass(input) THEN input ELSE key[p]}
              /\ UNCHANGED <<key, checked>>
         [] OTHER -> FALSE

Next == Edit \/ (\E p \in Workers : Step(p))
Spec == Init /\ [][Next]_vars /\ (\A p \in Workers : WF_vars(Step(p)))
ValidHit == \A p \in Workers : phase[p] = "hit" => key[p] \in checked
Finished == <>(\A p \in Workers : phase[p] \in {"done", "hit"})
=============================================================================
