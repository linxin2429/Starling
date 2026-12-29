--------------------------- MODULE Registration ---------------------------
\* p4-credentials §5.1、§5.5、§5.7、§10.3，p4-gateway §5.2。
\* services/device/internal/biz 的 PrepareRegistration、RegisterInTx（计划）。
\* 同一 mid 不能重复换凭据；等待期间设备行改变，必须重新准备。
\* 两次子设备注册与首次上线；仅记录代次，省略批量、名称冲突与签名。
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

Commit(m) ==
    /\ prepared[m] # 0 /\ ~activated /\ ~expired /\ rev <= 3
    /\ \A previous \in processed : m >= previous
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

Next == Connect \/ Activate \/ Expire
        \/ (\E m \in Requests : Prepare(m) \/ Commit(m) \/ Abort(m))
Spec == Init /\ [][Next]_vars
OneWritePerMessage == ~duplicate
FreshPreparation == ~stale
=============================================================================
