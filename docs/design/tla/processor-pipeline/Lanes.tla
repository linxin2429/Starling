------------------------------- MODULE Lanes -------------------------------
\* processor §6.12，biz/pipeline.go、data/plan_budget.go、pkg/mq/ingest。
\* 两个独立组，各一项，第一组可以任意停顿。抽象名额为一读、一写、一控制，
\* 把一次组内共享操作和全部回调的结束视为一步。忽略业务数据、实际时钟和门的其他原因。
EXTENDS Naturals
CONSTANTS Isolate, Independent, Notify, RequireReceipt, DropReferences
VARIABLES stage, hold, paused, sent, proof, refs
vars == <<stage,hold,paused,sent,proof,refs>>
Groups == {1,2}
Init ==
    /\ stage = <<"admit","admit">> /\ hold = {} /\ paused = FALSE /\ sent = {} /\ proof = {}
    /\ refs = {}
Wait(i) == i = 2 /\ ~Independent /\ stage[1] # "exit"
Advance(i) ==
    /\ stage[i] \notin {"exit","failed"} /\ ~Wait(i)
    /\ (stage[i] # "check" \/ Isolate \/ stage[3-i] # "write")
    /\ \E fail \in BOOLEAN :
        LET s == stage[i]
            n == CASE s = "admit" -> "open" [] s = "open" -> "write" [] s = "write" -> "check"
                   [] s = "check" -> "publish" [] s = "publish" -> "receipt"
                   [] OTHER -> "exit"
            next == IF fail THEN "failed" ELSE n
            keep == IF next \in {"failed","exit"} THEN hold \ {i} ELSE hold \cup {i} IN
        /\ stage' = [stage EXCEPT ![i] = next]
        /\ hold' = keep
        /\ refs' = IF i \in keep THEN refs \cup {i}
                   ELSE IF DropReferences THEN refs \ {i} ELSE refs
        /\ paused' = IF Notify THEN keep = Groups ELSE paused
        /\ sent' = IF s = "receipt" /\ (~fail \/ ~RequireReceipt) THEN sent \cup {i} ELSE sent
        /\ proof' = IF s = "receipt" /\ ~fail THEN proof \cup {i} ELSE proof
Next == \E i \in Groups : Advance(i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance(2))
NoLeak == <>[](stage[2] \in {"exit","failed"} /\ 2 \notin hold)
Gate == paused = (hold = Groups)
Receipt == sent \subseteq proof
Accounted == refs \subseteq hold
=============================================================================
