---------------------------- MODULE SubSession ----------------------------
\* p4-gateway §5.5、§5.6、§5.11～5.12、§6.2，pkg/session 与
\* services/connector/internal/biz/session.go 的子设备扩展。
\* 改挂后水位拒绝旧上下文；旧网关下线、节点回收不得删除接管者。
\* 只比较两个上下文的 revision，省略独立连接、其他子设备和防抖。
EXTENDS Naturals
CONSTANTS CheckFloor, CompareEpoch
VARIABLES moved, floor, nextEpoch, row, old, current, admittedStale
vars == <<moved, floor, nextEpoch, row, old, current, admittedStale>>

Init ==
    /\ moved = FALSE /\ floor = 1 /\ nextEpoch = 1
    /\ row = 0 /\ old = 0 /\ current = 0 /\ admittedStale = FALSE

Move == /\ ~moved /\ moved' = TRUE
        /\ UNCHANGED <<floor, nextEpoch, row, old, current, admittedStale>>

Revoke == /\ moved /\ floor' = 2
          /\ UNCHANGED <<moved, nextEpoch, row, old, current, admittedStale>>

\* 旧连接可能错过广播，在接管前发起带缓存的 claim。
Claim(rev) ==
    /\ IF rev = 1 THEN old = 0 /\ current = 0 ELSE moved /\ current = 0
    /\ ~CheckFloor \/ rev >= floor
    /\ row' = nextEpoch /\ nextEpoch' = nextEpoch + 1
    /\ IF rev = 1 THEN /\ old' = row' /\ UNCHANGED current
                  ELSE /\ current' = row' /\ UNCHANGED old
    /\ admittedStale' = (admittedStale \/ rev < floor)
    /\ UNCHANGED <<moved, floor>>

\* 只观察新会话仍在线的一段；控制消息和回收可重复到达。
ReleaseOld ==
    /\ old # 0
    /\ row' = IF ~CompareEpoch \/ row = old THEN 0 ELSE row
    /\ UNCHANGED <<moved, floor, nextEpoch, old, current, admittedStale>>

Next == Move \/ Revoke \/ Claim(1) \/ Claim(2) \/ ReleaseOld
Spec == Init /\ [][Next]_vars
WatermarkFences == ~admittedStale
NewSessionSurvives == current # 0 => row = current
=============================================================================
