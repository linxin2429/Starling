------------------------------ MODULE RecoveryOrder ---------------------------
(***************************************************************************)
(* p3-ingest-recovery §2、§3.2、§4.3。实现 services/data/internal/data/pg/ *)
(* ingest_recovery_{verify,model}.go。                                     *)
(* 静止现场的一张有效订单。提升后本机新 WAL 不能代替旧主 WAL 的回放。    *)
(* 新语义不得接纳允许超前 300 秒且叠加 2 秒偏差的旧点。                    *)
(* 不模拟签名、时钟源、WAL 内容与文件复制。                               *)
(***************************************************************************)
EXTENDS Naturals
CONSTANTS CheckReplay, StrictBoundary
VARIABLES kind, age, promoted, replayed, newWrites, valid, applied
vars == <<kind, age, promoted, replayed, newWrites, valid, applied>>
Init ==
    /\ kind \in {"timeline", "model"} /\ age = 0
    /\ promoted = FALSE /\ replayed = FALSE /\ newWrites = FALSE
    /\ valid = TRUE /\ applied = FALSE
Replay ==
    /\ kind = "timeline" /\ ~promoted /\ replayed' = TRUE
    /\ UNCHANGED <<kind, age, promoted, newWrites, valid, applied>>
Promote ==
    /\ kind = "timeline" /\ ~promoted /\ promoted' = TRUE
    /\ UNCHANGED <<kind, age, replayed, newWrites, valid, applied>>
AdvanceWAL ==
    /\ promoted /\ newWrites' = TRUE
    /\ UNCHANGED <<kind, age, promoted, replayed, valid, applied>>
Tick ==
    /\ age' \in {302, 303, 900} /\ age' > age
    /\ UNCHANGED <<kind, promoted, replayed, newWrites, valid, applied>>
ChangeScene ==
    /\ valid' = FALSE
    /\ UNCHANGED <<kind, age, promoted, replayed, newWrites, applied>>
Apply ==
    /\ valid /\ age < 900
    /\ IF kind = "timeline"
       THEN promoted /\ (replayed \/ (~CheckReplay /\ newWrites))
       ELSE IF StrictBoundary THEN age > 302 ELSE age >= 302
    /\ applied' = TRUE
    /\ UNCHANGED <<kind, age, promoted, replayed, newWrites, valid>>
Next == ~applied /\ (Replay \/ Promote \/ AdvanceWAL \/ Tick \/ ChangeScene \/ Apply)
Spec == Init /\ [][Next]_vars
OldTimelineReplayed == (applied /\ kind = "timeline") => replayed
DisjointModel == (applied /\ kind = "model") => age > 302
=============================================================================
