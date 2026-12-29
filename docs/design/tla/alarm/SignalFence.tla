--------------------------- MODULE SignalFence ----------------------------
\* alarm §6.1、6.2、7.2、17.2，services/alarm/internal/biz/{sync,apply,instance}.go。
\* 一个兼容且始终有权的键，旧尾号为 1 或 2。省略分页、失权跳过、手工处置。
\* 信号效果必须构成连续前缀；旧版交接证据齐全后不再依赖重投或新信号。
EXTENDS Naturals, Sequences
CONSTANTS CheckFence, ScanBuffered

Events == 1..3  \* 按交接后的逻辑顺序为 RAISE、CLEAR、RAISE，新版从 1 重新编号
VARIABLES tail, remote, phase, buffered, previous, current, ledger, active, opened, cleared, wake, available
durable == <<tail, remote, phase, buffered, previous, current, ledger, active, opened, cleared>>
vars == <<durable, wake, available>>

Init ==
    /\ tail \in {1, 2}
    /\ remote = FALSE
    /\ phase = "preparing"
    /\ buffered = {}
    /\ previous = 0 /\ current = 0 /\ ledger = <<>>
    /\ active = FALSE /\ opened = 0 /\ cleared = 0 /\ wake = FALSE
    /\ available = TRUE

\* 处理副本与依赖可任意失效或恢复，故障期间远端仍能切换，已暂存事实不会丢失。
Toggle ==
    /\ available' = ~available /\ UNCHANGED durable
    /\ wake' = FALSE
Operational == available /\ UNCHANGED available

\* 在确认切换前冻结旧信号。调用超时未生效为停顿，已生效但未收到结果时 remote 单独前进。
Switch ==
    /\ ~remote /\ phase = "preparing"
    /\ remote' = TRUE
    /\ UNCHANGED <<tail, phase, buffered, previous, current, ledger, active, opened, cleared, wake, available>>

Control ==
    /\ Operational
    /\ \/ /\ remote /\ phase = "preparing" /\ phase' = "handover"
       \/ /\ phase = "handover" /\ phase' = "sealed"
       \/ /\ phase = "sealed" /\ (previous = tail \/ ~CheckFence) /\ phase' = "active"
       \/ /\ phase # "disabled" /\ phase' = "disabled"
    /\ UNCHANGED <<tail, remote, buffered, previous, current, ledger, active, opened, cleared, wake>>

\* 入站与按封存尾号反查共用持久暂存。原动作始终可重投，重复 ID 返回现有记录。
Receive(i) ==
    /\ Operational
    /\ i <= tail \/ remote
    /\ phase # "disabled"
    /\ buffered' = buffered \cup {i}
    /\ wake' = TRUE
    /\ UNCHANGED <<tail, remote, phase, previous, current, ledger, active, opened, cleared>>

\* 锁策略、活动键和游标，单次提交一条。只有本键前缀完整后才能执行新版动作。
Apply(i) ==
    /\ Operational
    /\ i \in buffered /\ (wake \/ ScanBuffered)
    /\ IF i <= tail
          THEN /\ phase = "sealed" /\ i = previous + 1
               /\ previous' = i /\ UNCHANGED current
          ELSE /\ phase = "active" /\ i = tail + current + 1
               /\ current' = current + 1 /\ UNCHANGED previous
    /\ ledger' = Append(ledger, i)
    /\ active' = (i # 2)
    /\ opened' = IF i # 2 /\ ~active THEN opened + 1 ELSE opened
    /\ cleared' = IF i = 2 /\ active THEN cleared + 1 ELSE cleared
    /\ UNCHANGED <<tail, remote, phase, buffered, wake>>

Crash == wake /\ wake' = FALSE /\ UNCHANGED <<durable, available>>
DrainOld == \E i \in 1..tail : Apply(i)
Next == Switch \/ Control \/ Crash \/ Toggle \/ (\E i \in Events : Receive(i) \/ Apply(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(DrainOld)

OrderedEffects ==
    /\ ledger = SubSeq(<<1, 2, 3>>, 1, Len(ledger))
    /\ opened = (IF Len(ledger) = 3 THEN 2 ELSE IF Len(ledger) = 0 THEN 0 ELSE 1)
    /\ cleared = (IF Len(ledger) >= 2 THEN 1 ELSE 0)
    /\ active = (opened > cleared)

\* 不假设外部证据到达或故障停止。只有处理条件最终持续可用时才要求消化已在库的旧前缀。
OldPrefixDrains ==
    (<>[]available) =>
        ((phase = "sealed" /\ (1..tail) \subseteq buffered) ~> (previous = tail \/ phase = "disabled"))
=============================================================================
