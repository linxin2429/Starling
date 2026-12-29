--------------------------- MODULE RecipientScope ---------------------------
\* alarm §6.7、notify §6.2、6.3、17.2，services/notify/internal/biz/{resolve,recheck}.go。
\* 原意图发生于第一班，两位收件人，一个设备作用范围。省略地址格式、日历算法与人员上限。
\* 重试只缩小冻结的收件范围，离组后重入不能延续旧来源资格。
EXTENDS Naturals
CONSTANTS UseOriginalShift, CheckSegment
People == {1, 2}
VARIABLES shift, activeUsers, segment, snapshot, sends, invalid
vars == <<shift, activeUsers, segment, snapshot, sends, invalid>>

Init ==
    /\ shift = 1 /\ activeUsers = People /\ segment = 1
    /\ snapshot = {} /\ sends = 0 /\ invalid = FALSE
Rotate ==
    /\ shift = 1 /\ shift' = 2
    /\ UNCHANGED <<activeUsers, segment, snapshot, sends, invalid>>
Retire ==
    /\ \E u \in activeUsers : activeUsers' = activeUsers \ {u}
    /\ UNCHANGED <<shift, segment, snapshot, sends, invalid>>
Membership ==
    /\ segment \in {0, 1} /\ segment' = IF segment = 1 THEN 0 ELSE 2
    /\ UNCHANGED <<shift, activeUsers, snapshot, sends, invalid>>
Duty == IF UseOriginalShift THEN {1} ELSE {shift}
Freeze ==
    /\ snapshot = {} /\ segment = 1
    /\ snapshot' = Duty \cap activeUsers
    /\ UNCHANGED <<shift, activeUsers, segment, sends, invalid>>

\* 两次放行之间第一次必为明确拒绝。授权按设备原成员段核实，用户检查取原班次交集。
Authorize ==
    /\ sends < 2 /\ segment # 0 /\ (~CheckSegment \/ segment = 1)
    /\ \E u \in snapshot \cap Duty \cap activeUsers :
          invalid' = (invalid \/ u # 1 \/ segment # 1)
    /\ sends' = sends + 1
    /\ UNCHANGED <<shift, activeUsers, segment, snapshot>>
Next == Rotate \/ Retire \/ Membership \/ Freeze \/ Authorize
Spec == Init /\ [][Next]_vars
OriginalScope == ~invalid
=============================================================================
