------------------------------ MODULE Roster ------------------------------
\* telemetry-log §4.4，读者名单、位置副本与裁剪。
\* 三帧、容量两帧。读者 g 一直在线，读者 h 中途加入，也可能停用。单个读者内部的接管与重试见 Reader。
EXTENDS Naturals
CONSTANTS Listed, Hold, Retire
VARIABLES tail, first, g, h, reg, note, target, stop
vars == <<tail, first, g, h, reg, note, target, stop>>
N == 3
Min(x,y) == IF x <= y THEN x ELSE y
Init ==
    /\ tail = 0 /\ first = 1 /\ g = 0 /\ h = 0
    /\ reg = "no" /\ note = 0 /\ target = 0 /\ stop = FALSE
\* 容量用完时拒绝新帧，背压传回处理器。
Write ==
    /\ tail < N /\ tail-first+1 < 2 /\ tail' = tail+1
    /\ UNCHANGED <<first, g, h, reg, note, target, stop>>
ReadG == g < tail /\ g' = g+1 /\ UNCHANGED <<tail, first, h, reg, note, target, stop>>
ReadH ==
    /\ reg = "yes" /\ ~stop /\ h < tail /\ h+1 >= first /\ h' = h+1
    /\ UNCHANGED <<tail, first, g, reg, note, target, stop>>
\* 新读者先以位置 0 加入名单，阻止裁剪，再读日志末尾作为起点。破坏配置先读末尾，后加入名单。
Join ==
    /\ \/ /\ reg = "no" /\ ~stop /\ reg' = (IF Hold THEN "hold" ELSE "read") /\ note' = (IF Hold THEN 0 ELSE tail)
          /\ UNCHANGED h
       \/ /\ reg \in {"hold","read"} /\ reg' = "yes" /\ note' = 0
          /\ h' = IF reg = "hold" THEN tail ELSE note
    /\ UNCHANGED <<tail, first, g, target, stop>>
\* h 停用后不再读取，由部署工具移出名单。
Halt == ~stop /\ stop' = TRUE /\ UNCHANGED <<tail, first, g, h, reg, note, target>>
Leave == /\ Retire /\ stop /\ reg = "yes" /\ reg' = "gone"
         /\ UNCHANGED <<tail, first, g, h, note, target, stop>>
\* 裁剪先算目标再清理，两步之间可以插入任何动作。
Plan ==
    /\ LET low == IF reg \in {"hold","yes"} /\ Listed THEN Min(g, h) ELSE g IN
       target = 0 /\ low >= first /\ target' = low
    /\ UNCHANGED <<tail, first, g, h, reg, note, stop>>
Purge == target > 0 /\ first' = target+1 /\ target' = 0 /\ UNCHANGED <<tail, g, h, reg, note, stop>>
Next == Write \/ ReadG \/ ReadH \/ Join \/ Halt \/ Leave \/ Plan \/ Purge
Spec == Init /\ [][Next]_vars /\ WF_vars(Write) /\ WF_vars(ReadG) /\ WF_vars(ReadH) /\ WF_vars(Join)
        /\ WF_vars(Leave) /\ WF_vars(Plan) /\ WF_vars(Purge)
\* 名单中的读者还没有读过的帧不会被裁剪。
Retained == first <= g+1 /\ (reg = "yes" => first <= h+1)
\* 停用的读者不会使日志永久写满，全部帧最终被读取。
Drained == <>(g = N)
=============================================================================
