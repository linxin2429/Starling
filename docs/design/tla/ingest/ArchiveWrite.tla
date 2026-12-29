----------------------------- MODULE ArchiveWrite ----------------------------
(***************************************************************************)
(* data §6.1，p3-data §5.4、§5.6。实现 services/data/internal/biz/ingest  *)
(* 的 write.go、mirror.go 及 service/ingest_progress.go。                   *)
(* 完整属性需同时写入普通历史和资格镜像，不能把部分成功当作可确认。       *)
(* 同一消息的目标、主键与值已定。省略列合并、过期和无需写的技术事件。     *)
(***************************************************************************)
CONSTANT AllGroups
Groups == {"raw", "mirror"}
VARIABLES rows, confirmed, proved, ack
vars == <<rows, confirmed, proved, ack>>
Init == rows = {} /\ confirmed = {} /\ proved = FALSE /\ ack = FALSE

\* 服务端已写但超时与根本未写都不能确认。重投相同主键和值，覆盖写幂等。
Write(g) ==
    /\ ~proved /\ g \notin confirmed
    /\ rows' \in {rows, rows \cup {g}}
    /\ confirmed' \in {confirmed, confirmed \cup ({g} \cap rows')}
    /\ UNCHANGED <<proved, ack>>
Prove ==
    /\ IF AllGroups THEN confirmed = Groups ELSE confirmed # {}
    /\ proved' = TRUE /\ UNCHANGED <<rows, confirmed, ack>>
Crash ==
    /\ confirmed' = {} /\ UNCHANGED <<rows, proved, ack>>
Ack == proved /\ ack' = TRUE /\ UNCHANGED <<rows, confirmed, proved>>
Next == Prove \/ Crash \/ Ack \/ \E g \in Groups : Write(g)
Spec == Init /\ [][Next]_vars
CompleteBeforeAck == (proved \/ ack) => rows = Groups
=============================================================================
