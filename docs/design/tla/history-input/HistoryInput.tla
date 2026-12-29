--------------------------- MODULE HistoryInput ---------------------------
\* p4-dataplane.md §8.5，services/rule/internal/biz/workflow/history.go。
\* 一条补传，两组均命中，两个副本。兄弟事件占编号 0、1。忽略编码与目录内部交接。
\* 同组的输入、路径登记和动作视作一次事务。两个时刻的同一绑定均应产生一次动作。
\* 重启、应答丢失或原地续期可丢弃本地位置，已提交的组可从持久凭据跳过。
EXTENDS Naturals
CONSTANT Fault
Workers == 1..2
Groups == 1..2
Key(i) == IF Fault = "overlap" THEN i - 1 ELSE 499 + i
\* 两组的根、绑定和对象相同。只有受信的拆分组在根路径上额外按派生 MID 区分。
Path(i) == IF Fault = "shared" THEN 0 ELSE Key(i)
VARIABLES cursor, inbox, paths, applied, ack, recovering
vars == <<cursor, inbox, paths, applied, ack, recovering>>
Init ==
    /\ cursor = [w \in Workers |-> 1]
    /\ inbox = {0, 1}
    /\ paths = {}
    /\ applied = [i \in Groups |-> 0]
    /\ ack = FALSE /\ recovering = FALSE

Process(w) ==
    LET i == cursor[w] IN
    /\ i \in Groups
    /\ Key(i) \notin inbox \/ Fault # "stuck"
    /\ inbox' = inbox \cup {Key(i)}
    /\ paths' = IF Key(i) \in inbox THEN paths ELSE paths \cup {Path(i)}
    /\ applied' = IF (Key(i) \in inbox \/ Path(i) \in paths) /\ Fault # "repeat"
                  THEN applied ELSE [applied EXCEPT ![i] = @ + 1]
    /\ cursor' = [cursor EXCEPT ![w] = i + 1]
    /\ UNCHANGED <<ack, recovering>>

Restart(w) ==
    /\ ~recovering \/ w # 1
    /\ cursor' = [cursor EXCEPT ![w] = 1]
    /\ UNCHANGED <<applied, inbox, paths, ack, recovering>>

Confirm(w) ==
    /\ cursor[w] = 3 \/ (Fault = "partial" /\ cursor[w] = 2)
    /\ ack' = TRUE
    /\ UNCHANGED <<cursor, inbox, paths, applied, recovering>>

\* 环境可选择让第一个副本持续运行。没有此条件时允许无限次宕机。
Restore ==
    /\ recovering' = TRUE
    /\ UNCHANGED <<cursor, applied, inbox, paths, ack>>
Advance(w) == Process(w) \/ Confirm(w)
Next == Restore \/ \E w \in Workers : Advance(w) \/ Restart(w)
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance(1))
AtMostOnce == \A i \in Groups : applied[i] <= 1
AllBeforeAck == ack => \A i \in Groups : applied[i] > 0
EventualAck == recovering ~> ack
=============================================================================
