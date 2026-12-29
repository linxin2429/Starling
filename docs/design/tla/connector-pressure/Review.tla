------------------------------- MODULE Review -------------------------------
\* connector.md §6.4，biz/session。一个连接、一名调度者和一名工作者。
\* 通知可以重复、乱序或在复核中到达。抽象队列满后等待下一轮和复核失败退避。
EXTENDS Naturals
CONSTANT Fault
VARIABLES live, slot, again, need
vars == <<live, slot, again, need>>
Init == /\ live = TRUE /\ slot = "heap" /\ again = FALSE /\ need = FALSE
Due == /\ live /\ slot = "heap" /\ slot' = "taken"
       /\ UNCHANGED <<live, again, need>>
Dispatch == /\ live /\ slot = "taken"
            /\ slot' \in {"heap","work"} /\ UNCHANGED <<live, again, need>>
Change ==
    /\ live /\ need' = (slot = "work")
    /\ IF slot = "work"
          THEN /\ again' = (Fault # "lost") /\ UNCHANGED slot
          ELSE /\ slot' \in {"urgent", "work"} /\ UNCHANGED again
    /\ UNCHANGED live
Accept ==
    /\ live /\ slot = "urgent" /\ Fault # "ignored" /\ slot' = "work"
    /\ need' = FALSE /\ UNCHANGED <<live, again>>
Complete ==
    /\ slot = "work"
    /\ slot' = IF ~live /\ Fault # "closed" THEN "off"
               ELSE IF again THEN "urgent" ELSE "heap"
    /\ need' = (live /\ need) /\ again' = FALSE /\ UNCHANGED live
Close ==
    /\ live /\ live' = FALSE /\ again' = FALSE /\ need' = FALSE
    /\ slot' = IF slot = "work" THEN "work" ELSE "off"
Next == Due \/ Dispatch \/ Change \/ Accept \/ Complete \/ Close
Spec == Init /\ [][Next]_vars /\ WF_vars(Complete) /\ WF_vars(Accept)
\* 复核中收到的变更最终会启动下一次复核，或由断开连接结束。
Rechecked == need ~> ~need
NoRevival == ~live => slot \in {"off","work"}
NotLost == need => slot \in {"urgent","work"}
=============================================================================
