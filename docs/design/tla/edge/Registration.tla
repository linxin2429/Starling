--------------------------- MODULE Registration ---------------------------
\* p4-credentials §5.1、§5.5、§5.7、§10.3，p4-gateway §5.2。
\* services/device/internal/biz 的 PrepareRegistration、RegisterInTx（计划）。
\* 同一 mid 不能重复换凭据；等待期间设备行改变，必须重新准备。
\* 同刻两次申请最多一次换代，较晚请求已写入后，较早的不能改变其结果。
\* 1、2 代表同一网关请求的发出顺序，省略应答、批量、名称冲突与签名。
EXTENDS Naturals
CONSTANTS Inbox, CompareRevision
VARIABLES rev, session, activated, prepared, processed, duplicate, stale, expired
vars == <<rev, session, activated, prepared, processed, duplicate, stale, expired>>
Requests == {1, 2}

Init ==
    /\ rev = 1 /\ session = FALSE /\ activated = FALSE
    /\ prepared = [m \in Requests |-> 0] /\ processed = {}
    /\ duplicate = FALSE /\ stale = FALSE /\ expired = FALSE

Prepare(m) ==
    /\ prepared[m] = 0 /\ ~session /\ ~activated /\ ~expired
    /\ prepared' = [prepared EXCEPT ![m] = rev]
    /\ UNCHANGED <<rev, session, activated, processed, duplicate, stale, expired>>

At(m, tied) == IF tied THEN 1 ELSE m

Commit(m, tied, strict) ==
    /\ prepared[m] # 0 /\ ~activated /\ ~expired /\ rev <= 3
    /\ \A previous \in processed :
        At(m, tied) > At(previous, tied) \/ (~strict /\ At(m, tied) = At(previous, tied))
    /\ (~Inbox \/ m \notin processed) /\ (~CompareRevision \/ prepared[m] = rev)
    /\ prepared' = [prepared EXCEPT ![m] = 0]
    /\ duplicate' = (duplicate \/ m \in processed)
    /\ stale' = (stale \/ prepared[m] # rev)
    /\ processed' = processed \cup {m}
    /\ rev' = rev + 1
    /\ UNCHANGED <<session, activated, expired>>

Abort(m) ==
    /\ prepared[m] # 0
    /\ prepared' = [prepared EXCEPT ![m] = 0]
    /\ UNCHANGED <<rev, session, activated, processed, duplicate, stale, expired>>

Connect ==
    /\ ~session /\ session' = TRUE
    /\ UNCHANGED <<rev, activated, prepared, processed, duplicate, stale, expired>>

Activate ==
    /\ session /\ activated' = TRUE
    /\ UNCHANGED <<rev, session, prepared, processed, duplicate, stale, expired>>

Expire ==
    /\ expired' = TRUE
    /\ UNCHANGED <<rev, session, activated, prepared, processed, duplicate, stale>>

Next(tied, strict) ==
    \/ Connect \/ Activate \/ Expire
    \/ \E m \in Requests : Prepare(m) \/ Commit(m, tied, strict) \/ Abort(m)
Spec == Init /\ [][Next(FALSE, TRUE)]_vars
OriginalSpec == Init /\ [][Next(FALSE, FALSE)]_vars
SameTimeSpec == Init /\ [][Next(TRUE, TRUE)]_vars
OriginalTieSpec == Init /\ [][Next(TRUE, FALSE)]_vars
OneWritePerMessage == ~duplicate
FreshPreparation == ~stale
OneRotationAtSameTime == rev <= 2
LatestRequestHolds == [][2 \in processed => rev' = rev]_vars
=============================================================================
