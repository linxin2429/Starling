---------------------------- MODULE PublishBytes ----------------------------
\* connector.md §6.7，mochi Client.Read、engine/peer 与 uplink。两个同分区连接。
\* 每个请求占满一个抽象额度。省略另一分区、协议编码、网络耗时与已存在的发布去重。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES pc, held
vars == <<pc, held>>
Clients == {1, 2}
Active == {i \in Clients : pc[i] \in {"read", "queue", "async", "retry", "sync"}}
Init == /\ pc = [i \in Clients |-> "wait"] /\ held = {}

Admit(i) ==
    /\ pc[i] = "wait" /\ (held = {} \/ Fault = "late")
    /\ pc' = [pc EXCEPT ![i] = "read"] /\ held' = held \cup {i}

Process(i) ==
    /\ pc[i] = "read"
    /\ pc' = [pc EXCEPT ![i] = "queue"] /\ UNCHANGED held

Submit(i) ==
    /\ pc[i] = "queue"
    /\ \E path \in {"async", "sync"} :
          /\ pc' = [pc EXCEPT ![i] = path]
          /\ held' = IF Fault = "early" /\ path = "async" THEN held \ {i} ELSE held

Retry(i) ==
    /\ pc[i] \in {"async", "sync"}
    /\ pc' = [pc EXCEPT ![i] = "retry"] /\ UNCHANGED held

\* 读错、取消、同步或异步完成、超时均由最后的持有者收尾，晚到的 PubAck 不再归还。
Finish(i) ==
    /\ pc[i] # "done"
    /\ pc' = [pc EXCEPT ![i] = "done"]
    /\ held' = IF Fault = "leak" /\ pc[i] = "read" THEN held ELSE held \ {i}

Exit == /\ pc' = [i \in Clients |-> "done"] /\ held' = {}
Step(i) == Admit(i) \/ Process(i) \/ Submit(i) \/ Retry(i) \/ Finish(i)
Spec == Init /\ [][Exit \/ (\E i \in Clients : Step(i))]_vars
             /\ \A i \in Clients : WF_vars(Finish(i))
Bound == Cardinality(Active) <= 1
Covered == Active \subseteq held
Returned == <>(held = {} /\ \A i \in Clients : pc[i] = "done")
=============================================================================
