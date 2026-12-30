--------------------------- MODULE BuildCache ---------------------------
\* docs/design/ci-cache.md 的 Go 构建缓存，scripts/go_cache.py。
\* 旧工作树已有一个产物。新工作树可读取或再提交它，另有一个独占产物。
\* 文件发布和索引提交分开，省略散列碰撞、文件系统内部细节与永久阻塞。
CONSTANT Fault
VARIABLES old, phase, file, ref, private, done
vars == <<old, phase, file, ref, private, done>>
Init == /\ old = TRUE /\ phase = "idle" /\ file = TRUE
        /\ ref = FALSE /\ private = TRUE /\ done = FALSE
Drop == /\ old /\ old' = FALSE /\ UNCHANGED <<phase, file, ref, private, done>>
Use ==
    /\ UNCHANGED <<old, private, done>>
    /\ CASE phase = "idle" ->
            /\ phase' \in IF file THEN {"read", "stage"} ELSE {"stage"}
            /\ UNCHANGED <<file, ref>>
         [] phase = "stage" ->
            /\ phase' \in {"fail", "publish"}
            /\ ref' = (Fault = "early")
            /\ UNCHANGED file
         [] phase = "publish" ->
            /\ file' = TRUE /\ phase' \in {"read", "fail"}
            /\ UNCHANGED ref
         [] phase = "read" ->
            /\ phase' = "ok" /\ ref' = (Fault # "forget")
            /\ UNCHANGED file
         [] phase = "fail" ->
            /\ phase' = "idle" /\ UNCHANGED <<file, ref>>
         [] OTHER -> FALSE
Collect ==
    /\ ~old /\ (~done \/ phase = "ok")
    /\ (phase \in {"idle", "ok"} \/ Fault = "unlocked")
    /\ file' = (file /\ ref)
    /\ private' = (private /\ Fault = "leak")
    /\ done' = TRUE /\ UNCHANGED <<old, phase, ref>>
Next == Drop \/ Use \/ Collect
\* 已经开始的读写会返回（可失败）。读写间隙有回收机会时，最终有一轮取得独占锁。
Active == phase # "idle" /\ Use
Spec == Init /\ [][Next]_vars /\ WF_vars(Drop) /\ WF_vars(Active) /\ SF_vars(Collect)
Safe == (ref \/ phase \in {"read", "ok"}) => file
Reclaimed == <>~private
=============================================================================
