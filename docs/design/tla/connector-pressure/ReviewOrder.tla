---------------------------- MODULE ReviewOrder ----------------------------
\* connector.md §6.4。三个同一时刻到期的连接争用唯一空位。
\* 每次复核中都收到新通知，完成后立即重新入队。只观察原队列第二项。
EXTENDS Sequences
CONSTANT Fault
VARIABLES queue, seen
vars == <<queue, seen>>
Init == /\ queue = <<1, 2, 3>> /\ seen = FALSE
Serve == /\ seen' = (seen \/ Head(queue) = 2)
         /\ queue' = IF Fault = "unordered"
                     THEN <<queue[3], queue[2], queue[1]>>
                     ELSE Append(Tail(queue), Head(queue))
Spec == Init /\ [][Serve]_vars /\ WF_vars(Serve)
Progress == <>seen
=============================================================================
