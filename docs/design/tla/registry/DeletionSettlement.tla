------------------------- MODULE DeletionSettlement -------------------------
\* product.md §6.5、P-N-2，device.md §6.5。services/device/internal/{biz,data}/product_deleted.go。
\* 核实成功且创建已被排除。DeletionWindow 另查立碑前创建及重投冻结。此处从第一批
\* 选取设备开始，一台一批，创建分钟代表设备 ID。省略实际行锁、告警送达、人工审批过程。
\* 自动清理不得越界，确认时窗口内无余项、保留设备已告警。持续成功处理批次才能要求清空窗口。
EXTENDS Integers
CONSTANT Fault
VARIABLES sampled, header, live, removed, picked, phase, warned, turn, legacy
vars == <<sampled, header, live, removed, picked, phase, warned, turn, legacy>>

Init ==
    /\ sampled \in {2, 1440, 1446}
    /\ header \in {0, 7}
    /\ live \in {{1, 2}, {-5, -3, 1, 2}}
    /\ removed = {} /\ picked = {} /\ phase = "select"
    /\ warned = FALSE /\ turn = FALSE
    /\ legacy = (Fault = "empty")

\* 直接按样例列举预期下界，与待查算法分开。第 2 分钟可能收到未来时间 7。
Cutoff ==
    CASE header = 7 /\ sampled = 2 -> -3
      [] header = 7 /\ sampled # 2 -> 2
      [] header = 0 /\ sampled = 1446 -> 1
      [] OTHER -> -5
Expected == {d \in live : d > Cutoff}

Effective ==
    IF header < sampled - 1440 /\ Fault # "floor" THEN sampled - 1440
    ELSE IF header > sampled /\ Fault # "future" THEN sampled
    ELSE header
Window == {d \in live : d > Effective - 5 \/ (Fault = "equal" /\ d = Effective - 5)}

\* LIMIT 先截取最早创建的一台，外层加锁前允许另一事务删除它。
SelectBatch ==
    /\ phase = "select"
    /\ picked' = {d \in Window : \A e \in Window : d <= e}
    /\ phase' = "lock"
    /\ UNCHANGED <<live, removed, warned, turn>>

Commit ==
    LET found == picked \cap live IN
    /\ phase = "lock"
    /\ live' = live \ found
    /\ removed' = removed \cup found
    /\ picked' = {}
    /\ phase' = IF found = {} /\ (legacy \/ Window = {})
                   THEN "report" ELSE "select"
    /\ turn' = ~turn
    /\ UNCHANGED warned

\* 有保留设备时先发出告警信号再确认。丢失确认可重做，不能据此认定产品已清空。
Report ==
    /\ phase = "report"
    /\ warned' = (live \ Window # {} /\ Fault # "silent")
    /\ phase' = "ack"
    /\ UNCHANGED <<live, removed, picked, turn>>

\* 授权的 DeleteDevice。既可与自动清理竞争，也可在人工核准保留清单后执行。
DeleteDevice ==
    /\ \E d \in live : live' = live \ {d}
    /\ UNCHANGED <<removed, picked, phase, warned, turn>>

Retry ==
    /\ picked' = {} /\ phase' = "select" /\ warned' = FALSE
    \* 混跑对照只在新版已提交非空批次后才允许重投给旧版。
    /\ IF Fault = "mixed" /\ removed # {} THEN legacy' \in BOOLEAN ELSE UNCHANGED legacy
    /\ UNCHANGED <<live, removed, turn>>

Next ==
    /\ UNCHANGED <<sampled, header>>
    /\ (Retry \/ (UNCHANGED legacy /\ (SelectBatch \/ Commit \/ Report \/ DeleteDevice)))
Spec == Init /\ [][Next]_vars

Protected == \A d \in removed : d > Cutoff
Drained == phase = "ack" => Expected = {}
Reported == phase = "ack" /\ live # {} => warned
BatchProgress == ([]<>turn /\ []<>(~turn)) => <> (Expected = {})
=============================================================================
