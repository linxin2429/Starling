------------------------- MODULE RollingRelease -------------------------
\* 设计：p4-operations §5.3～5.5，p4-contracts §10，p4-acceptance §9.2。
\* 对应 deploy/helm/starling 的发布流程。格式 2 的在途计划不得交给旧副本，
\* IAM 仍处于 P4 时不能先回退路由。省略各开关等待时长、签名材料与容量。
EXTENDS Naturals
CONSTANTS InitialMixed, AllReady, Drain, KeepGateway, ProtectState
VARIABLES gateway, iam, readers, processor, enabled, pending, tenant
vars == <<gateway, iam, readers, processor, enabled, pending, tenant>>

Init ==
    /\ gateway = InitialMixed /\ readers = InitialMixed
    /\ iam = IF InitialMixed THEN 2 ELSE 0
    /\ processor = IF InitialMixed THEN 1 ELSE 0
    /\ enabled = FALSE /\ pending = FALSE /\ tenant = FALSE

RollGateway ==
    /\ IF gateway THEN (~KeepGateway \/ iam = 0) ELSE TRUE
    /\ gateway' = ~gateway
    /\ UNCHANGED <<iam, readers, processor, enabled, pending, tenant>>

RollIAM ==
    /\ gateway /\ readers /\ processor = 0
    /\ \/ /\ iam < 2 /\ iam' = iam + 1
       \/ /\ iam > 0 /\ (~ProtectState \/ ~tenant) /\ iam' = iam - 1
    /\ UNCHANGED <<gateway, readers, processor, enabled, pending, tenant>>

RollReaders ==
    /\ processor = 0 /\ readers' = ~readers
    /\ UNCHANGED <<gateway, iam, processor, enabled, pending, tenant>>

RollProcessor ==
    /\ iam = 2 /\ readers
    /\ \/ /\ processor < 2 /\ processor' = processor + 1
       \/ /\ processor > 0 /\ ~enabled /\ (~Drain \/ ~pending)
          /\ processor' = processor - 1
    /\ UNCHANGED <<gateway, iam, readers, enabled, pending, tenant>>

Flip ==
    /\ enabled \/ (processor > 0 /\ (~AllReady \/ processor = 2))
    /\ enabled' = ~enabled
    /\ UNCHANGED <<gateway, iam, readers, processor, pending, tenant>>

Traffic ==
    /\ pending \/ enabled
    /\ pending' = ~pending
    /\ UNCHANGED <<gateway, iam, readers, processor, enabled, tenant>>

DeleteTenant ==
    /\ enabled /\ ~tenant /\ tenant' = TRUE
    /\ UNCHANGED <<gateway, iam, readers, processor, enabled, pending>>

Next == RollGateway \/ RollIAM \/ RollReaders \/ RollProcessor \/ Flip
        \/ Traffic \/ DeleteTenant
Spec == Init /\ [][Next]_vars

CompatiblePlan == pending => (processor = 2 /\ readers)
LoginRoute == iam > 0 => gateway
TenantCompatible == tenant => iam = 2
=============================================================================
