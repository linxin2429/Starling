--------------------------- MODULE QuotaPreview ----------------------------
\* alarm §6.9、services/rule/internal/biz/catalog/simulation.go 和 pkg/ruleengine/step.go。
\* 一次本地预演，两桶均在到达前闭合。省去权属校验、实际派发和非平台对象。
EXTENDS Naturals, Sequences
CONSTANTS UseWindowEnd, RespectEffective
VARIABLES explicit, index, signals
vars == <<explicit, index, signals>>

Bucket == <<1, 3>>
Arrival == <<2, 4>>
Start == Arrival[1]
ValidFrom == IF explicit /\ RespectEffective THEN Start
             ELSE IF UseWindowEnd THEN Bucket[1] ELSE Start

Init == explicit \in BOOLEAN /\ index = 1 /\ signals = <<>>

Process ==
    /\ index <= 2
    /\ Arrival[index] >= Start
    /\ index' = index + 1
    /\ signals' = IF Bucket[index] < ValidFrom THEN signals
                  ELSE IF index = 1 THEN Append(signals, "raise")
                  ELSE IF Len(signals) = 1 THEN Append(signals, "clear") ELSE signals
    /\ UNCHANGED explicit

\* 已开始且输入固定的本地试算在调度下逐桶推进。
Spec == Init /\ [][Process]_vars /\ WF_vars(Process)
BothSignals == ~explicit => <>(signals = <<"raise", "clear">>)
RespectBoundary == explicit => Len(signals) = 0
=============================================================================
