---------------------------- MODULE DeviceRevision ----------------------------
\* connector §4.2 D1/D7、§6.2.2、§6.4、§8.2，ADR-0035。
\* services/connector/internal/biz/auth/auth.go 与 internal/data/registry/lua/
\* {claim,watermark}.lua。单设备，旧读取可晚于水位事件或换代返回。
\* 水位生效后新登记不能使用旧版本。省略同名重建、过高水位纠偏和证书链。
EXTENDS Naturals
CONSTANTS MaxRevision, CheckGeneration
VARIABLES source, floor, applied, loaded, current, invalid
vars == <<source, floor, applied, loaded, current, invalid>>

Init ==
    /\ source = 1 /\ floor = 0 /\ applied = FALSE
    /\ loaded = 0 /\ current = FALSE /\ invalid = FALSE

Load ==
    /\ loaded' = source /\ current' = TRUE
    /\ UNCHANGED <<source, floor, applied, invalid>>

Rotate ==
    /\ source = 1 /\ source' = 2
    /\ UNCHANGED <<floor, applied, loaded, current, invalid>>

\* 允许旧事件随后重投。只有收到最新事件，才开始要求新登记使用新版本。
Event(v) ==
    /\ v <= source
    /\ floor' = IF MaxRevision /\ floor > v THEN floor ELSE v
    /\ applied' = (applied \/ v = 2)
    /\ UNCHANGED <<source, loaded, current, invalid>>

\* slot 整体丢失，重建时生成新代号。旧缓存与新代号不再匹配。
Reset ==
    /\ floor' = 0 /\ current' = FALSE
    /\ UNCHANGED <<source, applied, loaded, invalid>>

Claim ==
    /\ loaded # 0 /\ loaded >= floor /\ (current \/ ~CheckGeneration)
    /\ invalid' = (applied /\ loaded < source)
    /\ UNCHANGED <<source, floor, applied, loaded, current>>

Next == Load \/ Rotate \/ Reset \/ Claim \/ (\E v \in 1..2 : Event(v))
Spec == Init /\ [][Next]_vars
FreshClaim == ~invalid
=============================================================================
