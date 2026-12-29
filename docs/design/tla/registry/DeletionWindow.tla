---------------------------- MODULE DeletionWindow ----------------------------
\* product.md §6.5、P-N-2 对照 device.md §6.5。services/device/internal/biz/product_deleted.go
\* 及 data/product_deleted.go。计数为零且产品删除已提交，事件 ce-time 为分钟 0。
\* 目标：迟到重投不能改变首批冻结的窗口。另按产品侧验收条件检查所有竞态设备。
EXTENDS Integers
CONSTANT Freeze
Times == {0, 1, 2, 1446}
VARIABLES now, devices, live, frozen, effective, ack
vars == <<now, devices, live, frozen, effective, ack>>

Init ==
    /\ now = 0
    /\ devices = {} /\ live = {}
    /\ frozen = -1 /\ effective = -1
    /\ ack = FALSE

AdvanceAmong(times) ==
    /\ now' \in {t \in times : t > now}
    /\ UNCHANGED <<devices, live, frozen, effective, ack>>

Advance == AdvanceAmong(Times)

\* 设备 ID 用创建分钟表示。失效广播漏收，仍能在缓存有效时创建设备。
Create ==
    /\ effective = -1 /\ now \in {1, 2} /\ now \notin devices
    /\ devices' = devices \cup {now}
    /\ live' = live \cup {now}
    /\ UNCHANGED <<now, frozen, effective, ack>>

Window(items, t) == {d \in items : d > t - 5}
Clamp == IF now > 1440 THEN now - 1440 ELSE 0

\* 两次查产品均返回不存在。每批缩小为一台，任一批后均可中断，重投可跨过 24 小时。
Batch ==
    LET t == IF effective = -1 \/ ~Freeze THEN Clamp ELSE effective
        eligible == Window(live, t)
    IN
    /\ effective' = t
    /\ frozen' = IF frozen = -1 THEN Clamp ELSE frozen
    /\ IF eligible = {} THEN live' = live
       ELSE \E d \in eligible : live' = live \ {d}
    /\ ack' = (eligible = {})
    /\ UNCHANGED <<now, devices>>

Next == Advance \/ Create \/ Batch
Spec == Init /\ [][Next]_vars

\* 独立对照：首次处理不晚于第 1440 分钟。首批之后仍可延迟到第 1446 分钟重投。
TimelyAdvance ==
    /\ AdvanceAmong(Times \cup {1440})
    /\ now' <= 1440 \/ frozen # -1
TimelyNext == TimelyAdvance \/ Create \/ Batch
TimelySpec == Init /\ [][TimelyNext]_vars

WindowFixed ==
    /\ effective = frozen
    /\ (ack => live = devices \ Window(devices, frozen))

\* 保持 device 侧的时间裁剪，核对 product 侧以原事件时间为界的验收条件。
ProductWindowClean == ack => Window(live, 0) = {}
=============================================================================
