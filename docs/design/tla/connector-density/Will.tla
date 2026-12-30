------------------------------- MODULE Will --------------------------------
\* connector §6.8，session.Connect、link.end 和异步遗嘱提交。
\* 两个设备争用仅够一条遗嘱的额度。抽象独立持有的正文，不模拟报文长度和协议解析。
EXTENDS Naturals, FiniteSets
CONSTANT Fault
Ids == {1,2}
VARIABLES phase, held
v == <<phase,held>>
Init == /\ phase = [i \in Ids |-> "new"] /\ held = {}
Take(i) == /\ phase[i] = "new" /\ (held = {} \/ Fault = "late")
           /\ phase' = [phase EXCEPT ![i] = "auth"] /\ held' = held \cup {i}
Register(i) == /\ phase[i] = "auth" /\ phase' = [phase EXCEPT ![i] = "online"] /\ UNCHANGED held
Transfer(i) == /\ phase[i] = "online" /\ phase' = [phase EXCEPT ![i] = "will"]
               /\ held' = IF Fault = "early" THEN held \ {i} ELSE held
Finish(i) == /\ phase[i] # "done" /\ phase' = [phase EXCEPT ![i] = "done"]
             /\ held' = IF Fault = "leak" /\ phase[i] = "auth" THEN held ELSE held \ {i}
Step(i) == Take(i) \/ Register(i) \/ Transfer(i) \/ Finish(i)
Spec == Init /\ [][\E i \in Ids : Step(i)]_v
        /\ \A i \in Ids : WF_v(phase[i] = "will" /\ Finish(i))
Bound == Cardinality(held) <= 1
Covered == \A i \in Ids : phase[i] \in {"auth","online","will"} => i \in held
Released == \A i \in Ids : (phase[i] \in {"will","done"}) ~> (i \notin held)
=============================================================================
