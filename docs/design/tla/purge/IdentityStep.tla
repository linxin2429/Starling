------------------------- MODULE IdentityStep ---------------------------
\* 设计：p4-iam §5.1、5.2、5.5、6、11。对应 api/proto/iot/iam/v1/auth_service.proto
\* 与 identity_provider_service.proto。第二步在锁内复核，同一绑定或时间步至多提交一次。
\* 两个并发请求、一个身份源。用布尔结果代表校验，不涉及口令、算法、密钥或令牌。
\* 省略外部目录同步、域名配置和通知，停用后的下次刷新不在本次提交内。
EXTENDS Naturals, FiniteSets
CONSTANTS Recheck, Serialize
VARIABLES mode, provider, linked, challenge, left, bound, used, pc, sessions, invalid
vars == <<mode, provider, linked, challenge, left, bound, used, pc, sessions, invalid>>
Requests == {1, 2}

Init ==
    /\ mode \in {"enroll", "verify", "held"}
    /\ provider = "on" /\ linked = TRUE
    /\ challenge = IF mode = "enroll" THEN "enroll" ELSE "verify"
    /\ left = 5 /\ bound = (mode # "enroll") /\ used = FALSE
    /\ pc = [i \in Requests |-> "new"]
    /\ sessions = {} /\ invalid = FALSE

Issue ==
    /\ challenge = "enroll"
    /\ challenge' = "issued"
    /\ UNCHANGED <<mode, provider, linked, left, bound, used, pc, sessions, invalid>>

Expire ==
    /\ challenge # "gone" /\ challenge' = "gone"
    /\ UNCHANGED <<mode, provider, linked, left, bound, used, pc, sessions, invalid>>

\* 只在 Valkey 原子扣减成功时进入事务。暂停状态只接收恢复码。
Read(i) ==
    /\ challenge \in {"issued", "verify"} /\ left > 0
    /\ pc[i] = "new" /\ provider = "on" /\ linked
    /\ left' = left - 1
    /\ pc' = [pc EXCEPT ![i] = "ready"]
    /\ UNCHANGED <<mode, provider, linked, challenge, bound, used, sessions, invalid>>

Error(i) ==
    /\ pc[i] = "ready"
    /\ pc' = [pc EXCEPT ![i] = "new"]
    /\ UNCHANGED <<mode, provider, linked, challenge, left, bound, used, sessions, invalid>>

Commit(i) ==
    /\ pc[i] = "ready"
    /\ Recheck => (provider = "on" /\ linked)
    /\ Serialize => (IF mode = "enroll" THEN ~bound ELSE ~used)
    /\ pc' = [pc EXCEPT ![i] = "committed"]
    /\ sessions' = sessions \cup {i}
    /\ bound' = TRUE /\ used' = TRUE
    /\ invalid' = (invalid \/ provider # "on" \/ ~linked)
    /\ UNCHANGED <<mode, provider, linked, challenge, left>>

Manage ==
    /\ \/ /\ provider = "on" /\ provider' = "off" /\ UNCHANGED linked
       \/ /\ provider = "off" /\ provider' = "deleting" /\ UNCHANGED linked
       \/ /\ provider = "deleting" /\ provider' = "gone" /\ linked' = FALSE
       \/ /\ linked /\ linked' = FALSE /\ UNCHANGED provider
    /\ UNCHANGED <<mode, challenge, left, bound, used, pc, sessions, invalid>>

Next == Issue \/ Expire \/ Manage \/ (\E i \in Requests : Read(i) \/ Error(i) \/ Commit(i))
Spec == Init /\ [][Next]_vars
AtMostOne == Cardinality(sessions) <= 1
CurrentIdentity == ~invalid
=============================================================================
