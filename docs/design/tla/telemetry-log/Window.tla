------------------------------ MODULE Window ------------------------------
\* telemetry-log §5，两条上行链路共用的窗口截点，以及日志模式的打开与关闭。
\* 三条上报按开关进入旧链路或原始日志。aware 表示来源代已登记原始日志，且只剩认识新布局的写入者。旧链路逐条完成，次序任意，证明方法见 ingest/WindowCoverage。
\* 省略脚本重试流、取样时钟和截点的多分区向量。原始日志第 2 条没有任何输出，用于检查空结果。
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Gate, Follow, Pending, Blank, Both, Atomic
VARIABLES legacy, legacyDone, raw, proc, std, wrote, open, stored, aware, on, turns, cut
vars == <<legacy, legacyDone, raw, proc, std, wrote, open, stored, aware, on, turns, cut>>
N == 3
Last == IF std = <<>> THEN 0 ELSE std[Len(std)]
Init ==
    /\ legacy = 0 /\ legacyDone = {} /\ raw = 0 /\ proc = 0 /\ std = <<>> /\ wrote = 0
    /\ open = {} /\ stored = {} /\ aware = FALSE /\ on = FALSE /\ turns = 0
    /\ cut = [st |-> "none", legacy |-> 0, raw |-> 0, all |-> 0, end |-> 0, clear |-> FALSE]
Accept ==
    /\ legacy+raw < N
    /\ IF on THEN raw' = raw+1 /\ UNCHANGED legacy ELSE legacy' = legacy+1 /\ UNCHANGED raw
    /\ UNCHANGED <<legacyDone, proc, std, wrote, open, stored, aware, on, turns, cut>>
\* 登记之前的检查点没有原始日志分量，此时开关不能打开，日志必为空。
Upgrade == /\ ~aware /\ aware' = TRUE
           /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, wrote, open, stored, on, turns, cut>>
Switch ==
    /\ turns < 2 /\ (on \/ aware \/ ~Gate) /\ on' = ~on /\ turns' = turns+1
    /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, wrote, open, stored, aware, cut>>
LegacyDone ==
    /\ \E i \in 1..legacy \ legacyDone : legacyDone' = legacyDone \cup {i}
    /\ UNCHANGED <<legacy, raw, proc, std, wrote, open, stored, aware, on, turns, cut>>
\* 处理器一次处理若干原始帧。全部没有输出时也写一帧，破坏配置跳过空帧。
Process ==
    /\ proc < raw
    /\ \E to \in proc+1..raw :
        /\ proc' = to
        /\ std' = IF ~Blank /\ proc+1 = 2 /\ to = 2 THEN std ELSE Append(std, to)
    /\ UNCHANGED <<legacy, legacyDone, raw, wrote, open, stored, aware, on, turns, cut>>
\* 时序库写入者按序推进。单条失败登记未决后继续，由重试补写。
Store ==
    /\ wrote < Len(std) /\ wrote' = wrote+1
    /\ \/ stored' = stored \cup {wrote+1} /\ UNCHANGED open
       \/ open' = open \cup {wrote+1} /\ UNCHANGED stored
    /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, aware, on, turns, cut>>
Resolve ==
    /\ \E f \in open : open' = open \ {f} /\ stored' = stored \cup {f}
    /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, wrote, aware, on, turns, cut>>
Cut ==
    /\ cut.st = "none"
    /\ cut' = [st |-> "cut", legacy |-> legacy, raw |-> IF aware THEN raw ELSE 0, all |-> raw, end |-> 0, clear |-> FALSE]
    /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, wrote, open, stored, aware, on, turns>>
\* 标准化日志末帧的来源位置越过截点后，固定该帧为写入目标。
Target ==
    /\ cut.st = "cut" /\ (1..cut.legacy \subseteq legacyDone \/ ~Both) /\ (Last >= cut.raw \/ ~Follow)
    /\ cut' = [cut EXCEPT !.st = "target", !.end = Len(std)]
    /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, wrote, open, stored, aware, on, turns>>
\* 位置和未决在同一个数据库快照中读取。破坏配置先查未决，之后再读位置。
Look ==
    /\ ~Atomic /\ cut.st = "target" /\ ~cut.clear /\ open \cap 1..cut.end = {}
    /\ cut' = [cut EXCEPT !.clear = TRUE]
    /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, wrote, open, stored, aware, on, turns>>
Ready ==
    /\ cut.st = "target" /\ wrote >= cut.end /\ (open \cap 1..cut.end = {} \/ ~Pending \/ cut.clear)
    /\ cut' = [cut EXCEPT !.st = "ready"]
    /\ UNCHANGED <<legacy, legacyDone, raw, proc, std, wrote, open, stored, aware, on, turns>>
Next == Accept \/ Upgrade \/ Switch \/ LegacyDone \/ Process \/ Store \/ Resolve \/ Cut \/ Target \/ Look \/ Ready
Spec == Init /\ [][Next]_vars /\ WF_vars(LegacyDone) /\ WF_vars(Process) /\ WF_vars(Store)
        /\ WF_vars(Resolve) /\ WF_vars(Target) /\ WF_vars(Ready)
\* 窗口可算时，截点之前接收的上报在两条链路上都已写完。
Complete == cut.st = "ready" =>
    /\ 1..cut.legacy \subseteq legacyDone
    /\ \E f \in 0..Len(std) : /\ cut.all <= (IF f = 0 THEN 0 ELSE std[f])
                             /\ 1..f \subseteq stored
\* 固定的截点最终可算，来源日志没有新数据时也一样。
Settles == (cut.st = "cut") ~> (cut.st = "ready")
=============================================================================
