---------------------------- MODULE PermitWindow ----------------------------
\* P3 运行设计 §4.1、rule-sink §5.1，services/rule/internal/data/sink/permit.go。
\* 签发与工作租约绑定；即使已经进入 SENDING，过期也不得再开始业务写出。
\* 同一意图的两代尝试，收到强复核通过后起初仍在许可时限内。
\* 不模拟实际权限计算、时钟误差、网络传输细节与远端结果。
CONSTANTS CheckHolder, CheckWrite
VARIABLES gen, phase, expired, writer, leaked
vars == <<gen, phase, expired, writer, leaked>>
Init ==
    /\ gen = 1 /\ phase = <<"checking", "idle">>
    /\ expired = {} /\ writer = 0 /\ leaked = FALSE

Issue(i) ==
    /\ phase[i] = "checking" /\ i \notin expired
    /\ CheckHolder => i = gen
    /\ phase' = [phase EXCEPT ![i] = "issued"]
    /\ leaked' = (leaked \/ i # gen)
    /\ UNCHANGED <<gen, expired, writer>>
Arm(i) ==
    /\ phase[i] = "issued" /\ i = gen /\ i \notin expired
    /\ phase' = [phase EXCEPT ![i] = "sending"]
    /\ UNCHANGED <<gen, expired, writer, leaked>>
Expire(i) ==
    /\ phase[i] # "idle" /\ i \notin expired
    /\ expired' = expired \cup {i}
    /\ UNCHANGED <<gen, phase, writer, leaked>>
\* 旧请求仍在路上，持有者在开始写出前退出或被回收。旧回复仍可以抵达签发事务。
Recover ==
    /\ gen = 1 /\ phase[1] \in {"checking","issued","abandoned"}
    /\ gen' = 2 /\ phase' = [phase EXCEPT ![2] = "checking"]
    /\ UNCHANGED <<expired, writer, leaked>>
Abandon(i) ==
    /\ phase[i] \in {"checking","issued"}
    /\ phase' = [phase EXCEPT ![i] = "abandoned"]
    /\ UNCHANGED <<gen, expired, writer, leaked>>
Write(i) ==
    /\ phase[i] = "sending" /\ writer = 0
    /\ CheckWrite => i \notin expired
    /\ writer' = IF i \in expired THEN 3 ELSE i
    /\ phase' = [phase EXCEPT ![i] = "sent"]
    /\ UNCHANGED <<gen, expired, leaked>>
Next == Recover \/ (\E i \in {1,2} : Issue(i) \/ Arm(i) \/ Expire(i) \/ Write(i) \/ Abandon(i))
Spec == Init /\ [][Next]_vars
CurrentHolderOnly == ~leaked
StartsBeforeExpiry == writer # 3
=============================================================================
