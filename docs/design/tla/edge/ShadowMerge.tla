---------------------------- MODULE ShadowMerge ---------------------------
\* p4-device-ops §5.1～5.3、§6.1、§12.2，services/device/internal/biz
\* 的影子合并和规则写入（计划 DO-4、DO-6）。一键，两次无版本报告。
\* 不保留已达成的期望，旧报告不得逆写，旧动作不能覆盖较新的人工写入。
\* 省略文档编码、删除和通知投递，只观察幂等记录保留期内。
EXTENDS Naturals
CONSTANTS DropMatched, CompareTime, LogAction
VARIABLES reported, desired, latest, action, manualAfter
vars == <<reported, desired, latest, action, manualAfter>>

Init ==
    /\ reported = 0 /\ desired = 0 /\ latest = 0
    /\ action = FALSE /\ manualAfter = FALSE

Delta(d, r) == IF DropMatched /\ d = r THEN 0 ELSE d

Report(t) ==
    /\ ~CompareTime \/ t >= latest
    /\ reported' = t /\ desired' = Delta(desired, t)
    /\ latest' = IF t > latest THEN t ELSE latest
    /\ UNCHANGED <<action, manualAfter>>

Rule ==
    /\ ~LogAction \/ ~action
    /\ action' = TRUE /\ desired' = Delta(1, reported)
    /\ UNCHANGED <<reported, latest, manualAfter>>

Manual ==
    /\ manualAfter' = action /\ desired' = Delta(2, reported)
    /\ UNCHANGED <<reported, latest, action>>

Next == Rule \/ Manual \/ Report(1) \/ Report(2)
Spec == Init /\ [][Next]_vars
UnmatchedOnly == desired # 0 => desired # reported
LatestReport == reported = latest
RetryPreservesManual == manualAfter => desired # 1
=============================================================================
