---------------------------- MODULE Authority ---------------------------
\* 设计：p4-iam §5.6、5.7、11。接口：api/proto/iot/iam/v1/user_service.proto、
\* resource_grant_service.proto。三员任免必须互斥且保留最后一人；授权只能放宽范围。
\* 同一普通租户的两个安全管理员、一个目标用户、一个静态组、一个缓存。
\* 不含超级管理员、升级前遗留绑定、跨库成员修改与缓存回填在途请求。
EXTENDS Naturals, FiniteSets
CONSTANTS CheckUnion, LockDismiss, CheckPermission
VARIABLES officers, prepared, duties, grant, cached, expired, forbidden
vars == <<officers, prepared, duties, grant, cached, expired, forbidden>>
Classes == {"system", "security", "audit"}

Init ==
    /\ officers = {"a", "b"} /\ prepared = {} /\ duties = {}
    /\ grant = TRUE /\ cached = FALSE /\ expired = FALSE /\ forbidden = FALSE

\* 两个管理员分别发起对方的免职，准备阶段都可能看到两名在任者。
Prepare(o) ==
    /\ o \in officers /\ Cardinality(officers) > 1
    /\ prepared' = prepared \cup {o}
    /\ UNCHANGED <<officers, duties, grant, cached, expired, forbidden>>

Dismiss(o) ==
    /\ o \in prepared
    /\ LockDismiss => Cardinality(officers) > 1
    /\ officers' = officers \ {o} /\ prepared' = prepared \ {o}
    /\ UNCHANGED <<duties, grant, cached, expired, forbidden>>

\* 以合并后的类别表示同一个非特权目标用户的全部角色权限。
Assign(d) ==
    /\ CheckUnion => Cardinality(duties \cup {d}) <= 1
    /\ duties' = duties \cup {d}
    /\ UNCHANGED <<officers, prepared, grant, cached, expired, forbidden>>

Fill ==
    /\ grant /\ ~expired /\ cached' = TRUE
    /\ UNCHANGED <<officers, prepared, duties, grant, expired, forbidden>>

Revoke ==
    /\ grant /\ grant' = FALSE
    /\ UNCHANGED <<officers, prepared, duties, cached, expired, forbidden>>

\* 失效广播可能丢失。时间推进到缓存期限或授权到期时，读取端须排除该项。
Invalidate ==
    /\ ~grant /\ cached /\ cached' = FALSE
    /\ UNCHANGED <<officers, prepared, duties, grant, expired, forbidden>>

Expire ==
    /\ ~expired /\ expired' = TRUE
    /\ UNCHANGED <<officers, prepared, duties, grant, cached, forbidden>>

ReadDevice(permit) ==
    /\ cached
    /\ CheckPermission => (permit /\ ~expired)
    /\ forbidden' = (forbidden \/ ~permit \/ expired)
    /\ UNCHANGED <<officers, prepared, duties, grant, cached, expired>>

Next == (\E o \in officers : Prepare(o) \/ Dismiss(o))
        \/ (\E d \in Classes : Assign(d))
        \/ Fill \/ Revoke \/ Invalidate \/ Expire
        \/ (\E permit \in BOOLEAN : ReadDevice(permit))
Spec == Init /\ [][Next]_vars
HasOfficer == officers # {}
Separation == Cardinality(duties) <= 1
ScopeOnly == ~forbidden
=============================================================================
