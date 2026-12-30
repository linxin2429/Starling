------------------------------- MODULE Writer -------------------------------
\* connector §6.11，mochi Client.WriteLoop、Server.deliverToClient 与 Stop。
\* 按队列锁确定的顺序编号，三次投递，两个排队位置、一个正在写的位置。
\* 不模拟同步控制包、字节流或设备应答。已开始的写会返回或被独立时限中断。
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLES accepted, q, current, written, workers, leaving, closed, held
vars == <<accepted,q,current,written,workers,leaving,closed,held>>
Items(t) == {t[i] : i \in 1..Len(t)}
Active == IF current = 0 THEN {} ELSE {current}
Init == /\ accepted = 0 /\ q = <<>> /\ current = 0 /\ written = <<>>
        /\ workers = 0 /\ leaving = FALSE /\ closed = FALSE /\ held = {}

Enqueue ==
    /\ ~closed /\ accepted < 3 /\ Len(q) < 2
    /\ accepted' = accepted + 1
    /\ q' = Append(q, accepted + 1)
    /\ held' = held \cup {accepted + 1}
    /\ workers' = IF workers = 0 \/ Fault = "double" THEN workers + 1 ELSE workers
    /\ UNCHANGED <<current, written, leaving, closed>>

Pick ==
    /\ workers > 0 /\ ~leaving /\ Len(q) > 0 /\ current = 0
    /\ IF Fault = "lifo"
          THEN /\ current' = q[Len(q)] /\ q' = SubSeq(q,1,Len(q)-1)
          ELSE /\ current' = Head(q) /\ q' = Tail(q)
    /\ UNCHANGED <<accepted,written,workers,leaving,closed,held>>

\* 关闭时可能已经发送。报错后不能在残缺的字节流上续写。
EndWrite ==
    /\ current # 0 /\ current' = 0
    /\ \/ /\ written' = Append(written,current) /\ held' = held \ {current}
          /\ UNCHANGED <<q,closed>>
       \/ /\ closed' = TRUE /\ held' = {} /\ q' = <<>> /\ UNCHANGED written
    /\ UNCHANGED <<accepted,workers,leaving>>

Stop ==
    /\ ~closed /\ closed' = TRUE /\ q' = <<>>
    /\ held' = IF Fault = "early" THEN {} ELSE Active
    /\ UNCHANGED <<accepted,current,written,workers,leaving>>

ObserveEmpty ==
    /\ workers > 0 /\ current = 0 /\ ~leaving /\ Len(q) = 0
    /\ leaving' = TRUE
    /\ UNCHANGED <<accepted,q,current,written,workers,closed,held>>
Handoff ==
    /\ leaving /\ leaving' = FALSE
    /\ workers' = IF Len(q) = 0 \/ Fault = "lost" THEN workers - 1 ELSE workers
    /\ UNCHANGED <<accepted,q,current,written,closed,held>>

Work == Pick \/ EndWrite \/ ObserveEmpty \/ Handoff
Spec == Init /\ [][Enqueue \/ Work \/ Stop]_vars /\ WF_vars(Work)
Single == workers <= 1
FIFO == \A i \in 1..Len(written) : written[i] = i
Retained == held = (Items(q) \cup Active)
Progress == <>[](workers = 0 /\ held = {} /\ (closed \/ Len(written) = accepted))
=============================================================================
