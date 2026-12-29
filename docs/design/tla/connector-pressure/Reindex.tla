----------------------------- MODULE Reindex -----------------------------
\* connector.md §6.9，session.reindex。一个批次中的旧连接与同键的关闭、接管、清理。
\* 把有序取得的互斥锁投影到该键，省略跨槽租约、已独立建模的晚到写和网络重试。
EXTENDS Naturals
CONSTANT Fault
VARIABLES owner, indexed, phase, released
vars == <<owner,indexed,phase,released>>
Init == /\ owner = "old" /\ indexed = TRUE /\ phase = "snapshot" /\ released = FALSE
Lock == /\ phase = "snapshot"
        /\ phase' = IF owner = "old" \/ Fault = "stale" THEN "write" ELSE "done"
        /\ UNCHANGED <<owner,indexed,released>>
Index == /\ phase = "write" /\ phase' = "done"
         /\ indexed' = TRUE /\ UNCHANGED <<owner,released>>
Disconnect == /\ owner # "none" /\ owner' = "none"
              /\ UNCHANGED <<indexed,phase,released>>
Release == /\ owner = "none" /\ (phase # "write" \/ Fault = "unlock")
           /\ released' = TRUE /\ indexed' = FALSE /\ UNCHANGED <<owner,phase>>
Takeover == /\ phase # "write" /\ owner' = "new" /\ indexed' = TRUE /\ released' = FALSE
            /\ UNCHANGED phase
Next == Lock \/ Index \/ Disconnect \/ Release \/ Takeover
Spec == Init /\ [][Next]_vars /\ WF_vars(Index)
NoResurrection == released => ~indexed
=============================================================================
