------------------------------ MODULE ExportTask ------------------------------
(***************************************************************************)
(* p3-data §6.2。实现 services/data/internal/biz/export/worker.go、          *)
(* services/data/internal/data/pg/export_{step,hooks}.go 和 pkg/lro。       *)
(* 同一步两个候选只能上传胜者的字节。已取消的任务不得成功，终态只扣一次。 *)
(* 从初始化成功开始，固定一个读取批次和一片，省略打包、权限复核与清理。   *)
(***************************************************************************)
EXTENDS Naturals
CONSTANTS CheckStep, CheckTerminal
Workers == {"a", "b"}
Terminal == {"success", "canceled", "failed"}
VARIABLES task, prepared, winner, part, object, cancel, releases
vars == <<task, prepared, winner, part, object, cancel, releases>>
Init ==
    /\ task = "read" /\ prepared = [w \in Workers |-> "idle"]
    /\ winner = "none" /\ part = "none" /\ object = "none"
    /\ cancel = FALSE /\ releases = 0

\* 读取时产生独立暂存件，完成时已调用 Complete 或核对唯一目标的 Head。
Prepare(w) ==
    /\ prepared[w] = "idle" /\ task \in {"read", "complete"} /\ ~cancel
    /\ prepared' = [prepared EXCEPT ![w] = task]
    /\ object' = IF task = "complete" THEN part ELSE object
    /\ UNCHANGED <<task, winner, part, cancel, releases>>
Crash(w) ==
    /\ prepared' = [prepared EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<task, winner, part, object, cancel, releases>>
Select(w) ==
    /\ prepared[w] = "read" /\ task \notin Terminal /\ ~cancel
    /\ CheckStep => task = "read"
    /\ winner' = w /\ task' = "upload"
    /\ prepared' = [prepared EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<part, object, cancel, releases>>
Upload ==
    /\ task = "upload" /\ ~cancel
    /\ part' = winner /\ task' \in {"upload", "complete"}
    /\ UNCHANGED <<prepared, winner, object, cancel, releases>>
Finish(w) ==
    /\ prepared[w] = "complete"
    /\ CheckTerminal => (task = "complete" /\ ~cancel)
    /\ task' = "success" /\ prepared' = [prepared EXCEPT ![w] = "idle"]
    /\ releases' = releases + 1
    /\ UNCHANGED <<winner, part, object, cancel>>
Cancel ==
    /\ task \notin Terminal /\ cancel' = TRUE
    /\ UNCHANGED <<task, prepared, winner, part, object, releases>>
Abort ==
    /\ task \notin Terminal /\ releases' = releases + 1
    /\ task' = IF cancel THEN "canceled" ELSE "failed"
    /\ UNCHANGED <<prepared, winner, part, object, cancel>>
Next ==
    \/ Upload \/ Cancel \/ Abort
    \/ \E w \in Workers : Prepare(w) \/ Crash(w) \/ Select(w) \/ Finish(w)
Spec == Init /\ [][Next]_vars
FrozenPart == part # "none" => part = winner
SingleTerminal ==
    /\ releases = (IF task \in Terminal THEN 1 ELSE 0)
    /\ task = "success" => (~cancel /\ object = winner /\ object # "none")
=============================================================================
