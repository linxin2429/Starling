-------------------------- MODULE TopologyOrder ---------------------------
\* p4-gateway §5.1、§6.1、§9，services/device/internal/biz（计划 GW-4）。
\* 一台子设备，旧网关 A 的 add、delete 和新网关 B 的改挂。
\* 早于或等于已成功请求的操作不得改变归属，包括无变化的 200。
\* 省略签名、容量与批次。编号是接收顺序，数据库只比较接收时刻。
EXTENDS Naturals
CONSTANTS RecordNoChange, SameTime
VARIABLES owner, watermark, newest
vars == <<owner, watermark, newest>>

Init == /\ owner \in {"none", "A"}
        /\ watermark = 0
        /\ newest = 0

At(i) == IF i = 2 /\ SameTime THEN 1 ELSE i
Target(i) == CASE i = 1 -> "A" [] i = 2 -> "none" [] i = 3 -> "B"

\* 只删除本人的归属。成功而无变化时，水位也只增不减。
Apply(i, allowTie) ==
    LET dest == IF i = 2 /\ owner # "A" THEN owner ELSE Target(i)
    IN  /\ dest = owner \/ At(i) > watermark \/ (allowTie /\ At(i) = watermark)
        /\ owner' = dest
        /\ watermark' = IF (dest # owner \/ RecordNoChange) /\ At(i) > watermark
                        THEN At(i) ELSE watermark
        /\ newest' = IF i > newest THEN i ELSE newest

Next(allowTie) == \E i \in 1..3 : Apply(i, allowTie)
Spec == Init /\ [][Next(FALSE)]_vars
OriginalSpec == Init /\ [][Next(TRUE)]_vars
LatestSuccess == newest # 0 => owner = Target(newest)
StableAtWatermark == [][watermark' = watermark => owner' = owner]_vars
=============================================================================
