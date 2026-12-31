------------------------- MODULE PurgeRole -------------------------
\* p4-operations §3.1，apps/iotctl/internal/pginit。一个服务在会话锁内
\* 重复执行准备账号、授权。数据库已存在，省略其他角色、超时值和 SQL。
CONSTANTS CheckRole, KeepPassword
VARIABLES account, original, granted, busy
vars == <<account, original, granted, busy>>

Init ==
    /\ account \in {"absent", "privileged", "old"}
    /\ original = account
    /\ granted = FALSE /\ busy = FALSE

\* 角色事务原子提交；缺少所需口令、属性冲突或中途退出时没有新授权。
Prepare ==
    /\ ~busy /\ (~CheckRole \/ account # "privileged")
    /\ account' = IF account = "absent" \/ (~KeepPassword /\ account = "old")
                   THEN "new" ELSE account
    /\ busy' = TRUE /\ UNCHANGED <<granted, original>>

Finish ==
    /\ busy /\ busy' = FALSE
    /\ granted' \in {granted, TRUE}
    /\ UNCHANGED <<account, original>>

Spec == Init /\ [][Prepare \/ Finish]_vars
Isolated == granted => account \in {"old", "new"}
Preserved == original = "old" => account = "old"
=====================================================================
