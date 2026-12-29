--------------------------- MODULE TenantBinding --------------------------
\* p4-credentials §6、§7、§10.1，services/pki/internal/biz 和
\* services/device/internal/biz 的 ProvisionDevice、BindDeviceCertificate（计划）。
\* 同名并发续做共享设备。绑定提交时 CA 仍须允许；删除终态不能留下有效绑定。
\* 一张租户 CA、一张待绑定证书、两条连接。省略产品移除和序列号冲突。
CONSTANTS Recheck, WaitRevoke
VARIABLES ca, pc, device, binding, invalidBind
vars == <<ca, pc, device, binding, invalidBind>>
Clients == {"A", "B"}

Init ==
    /\ ca = "pending" /\ pc = [c \in Clients |-> "start"]
    /\ device = FALSE /\ binding = "none" /\ invalidBind = FALSE

Admin ==
    /\ ca' \in CASE ca = "pending" -> {"enabled", "deleted"}
                  [] ca = "enabled" -> {"disabled", "deleting"}
                  [] ca = "disabled" -> {"enabled", "deleting"}
                  [] OTHER -> {}
    /\ UNCHANGED <<pc, device, binding, invalidBind>>

Check(c) ==
    /\ pc[c] = "start" /\ ca = "enabled" /\ binding = "none"
    /\ pc' = [pc EXCEPT ![c] = "checked"]
    /\ UNCHANGED <<ca, device, binding, invalidBind>>

Provision(c) ==
    /\ pc[c] = "checked" /\ device' = TRUE
    /\ pc' = [pc EXCEPT ![c] = "created"]
    /\ UNCHANGED <<ca, binding, invalidBind>>

Bind(c) ==
    /\ pc[c] = "created" /\ binding = "none"
    /\ (~Recheck \/ ca = "enabled")
    /\ binding' = "bound" /\ pc' = [pc EXCEPT ![c] = "start"]
    /\ invalidBind' = (invalidBind \/ ca # "enabled")
    /\ UNCHANGED <<ca, device>>

Disconnect(c) ==
    /\ pc' = [pc EXCEPT ![c] = "start"]
    /\ UNCHANGED <<ca, device, binding, invalidBind>>

Sweep ==
    /\ ca = "deleting"
    /\ IF WaitRevoke /\ binding = "bound"
       THEN /\ binding' = "revoked" /\ UNCHANGED ca
       ELSE /\ ca' = "deleted" /\ UNCHANGED binding
    /\ UNCHANGED <<pc, device, invalidBind>>

Next == Admin \/ Sweep \/ (\E c \in Clients : Check(c) \/ Provision(c) \/ Bind(c) \/ Disconnect(c))
Spec == Init /\ [][Next]_vars
IssuedWhileEnabled == ~invalidBind
CleanupBeforeRemoval == ca = "deleted" => binding # "bound"
=============================================================================
