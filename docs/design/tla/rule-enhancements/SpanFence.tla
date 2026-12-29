------------------------------ MODULE SpanFence ------------------------------
\* rule-control.md §5.1。services/command/internal 拟增所有写者的影响登记和范围核对。
\* 一个原动作、一个竞争写者和一次核对。先取产品再取设备锁，抽象为一个串行化点。
\* 旧写者可能未登记，退役时须把未涵盖的历史封为缺口。省略具体时钟误差与多控制域。
EXTENDS Naturals
CONSTANTS Mixed, Fault
VARIABLES old, past, prepared, registered, wrote, gap, answer
vars == <<old, past, prepared, registered, wrote, gap, answer>>

Init ==
    /\ old = Mixed /\ past = FALSE /\ prepared = FALSE
    /\ registered = FALSE /\ wrote = FALSE /\ gap = FALSE /\ answer = "open"

Prepare ==
    /\ ~past /\ prepared' = TRUE
    /\ UNCHANGED <<old, past, registered, wrote, gap, answer>>
Lose ==
    /\ prepared' = FALSE
    /\ UNCHANGED <<old, past, registered, wrote, gap, answer>>

\* 写出许可必须在登记提交之后，超时不明时先查登记。过窗后不能沿用旧检查时间。
Register ==
    /\ prepared /\ ~old /\ (~past \/ Fault = "stale")
    /\ registered' = TRUE
    /\ UNCHANGED <<old, past, prepared, wrote, gap, answer>>
Write ==
    /\ ~past /\ prepared /\ (registered \/ old \/ Fault = "before")
    /\ wrote' = TRUE
    /\ UNCHANGED <<old, past, prepared, registered, gap, answer>>

Retire ==
    /\ old /\ old' = FALSE
    /\ gap' = TRUE
    /\ UNCHANGED <<past, prepared, registered, wrote, answer>>
Pass ==
    /\ past' = TRUE /\ UNCHANGED <<old, prepared, registered, wrote, gap, answer>>

Check ==
    /\ past /\ answer = "open" /\ Fault # "lost"
    /\ answer' = IF (old \/ gap) /\ Fault # "mixed" THEN "unknown"
                 ELSE IF registered THEN "overlap" ELSE "unique"
    /\ UNCHANGED <<old, past, prepared, registered, wrote, gap>>

Next == Prepare \/ Lose \/ Register \/ Write \/ Retire \/ Pass \/ Check
Spec == Init /\ [][Next]_vars /\ WF_vars(Check)
TypeOK ==
    /\ {old, past, prepared, registered, wrote, gap} \subseteq BOOLEAN
    /\ answer \in {"open","unique","overlap","unknown"}
Sound == answer = "unique" => ~wrote /\ ~registered /\ ~old /\ ~gap
Checked == past ~> (answer # "open")
=============================================================================
