----------------------------- MODULE PackageQuota -----------------------------
\* ota.md §6.8、§7.1、§8.5 与 p4-quota.md §6.1。对应 services/ota/internal/biz/pkgs（设计阶段）。
\* 两个不同包竞争租户最后一份存储。扣减与资源状态同事务，失败和删除不得重复退款。
\* 部署必须有实机验证。省略签名、对象清扫和任务引用，将每份声明大小取为一。
EXTENDS Integers, FiniteSets
CONSTANTS Conditional, RefundOnce, RequireUpgrade
VARIABLES pkg, used, snapshot, proven
vars == <<pkg, used, snapshot, proven>>
Ids == {1, 2}
Occupies == {"uploading", "checking", "unverified", "verified"}
Init ==
    /\ pkg = [p \in Ids |-> "new"]
    /\ used = 0 /\ snapshot = {} /\ proven = {}
Read(p) ==
    /\ pkg[p] = "new" /\ used < 1
    /\ snapshot' = snapshot \cup {p}
    /\ UNCHANGED <<pkg, used, proven>>
Create(p) ==
    /\ p \in snapshot /\ (~Conditional \/ used < 1)
    /\ snapshot' = snapshot \ {p}
    /\ pkg' = [pkg EXCEPT ![p] = "uploading"]
    /\ used' = used + 1
    /\ UNCHANGED proven
Check(p, result) ==
    /\ (pkg[p] = "uploading" /\ result = "checking")
       \/ (pkg[p] = "checking" /\ result \in {"failed", "unverified"})
    /\ pkg' = [pkg EXCEPT ![p] = result]
    /\ used' = IF result = "failed" THEN used - 1 ELSE used
    /\ UNCHANGED <<snapshot, proven>>
\* 此处只枚举成功完成且没有失败的验证任务，区分唯一成功设备是否已经运行目标版本。
Verify(p, already) ==
    /\ pkg[p] = "unverified"
    /\ ~RequireUpgrade \/ ~already
    /\ pkg' = [pkg EXCEPT ![p] = "verified"]
    /\ proven' = IF already THEN proven ELSE proven \cup {p}
    /\ UNCHANGED <<used, snapshot>>
Delete(p) ==
    /\ pkg[p] \in Occupies \cup {"failed"}
    /\ pkg' = [pkg EXCEPT ![p] = "deleted"]
    /\ used' = IF RefundOnce /\ pkg[p] = "failed" THEN used ELSE used - 1
    /\ UNCHANGED <<snapshot, proven>>
Next == \E p \in Ids :
    \/ Read(p) \/ Create(p) \/ Delete(p)
    \/ \E r \in {"checking", "failed", "unverified"} : Check(p, r)
    \/ \E a \in BOOLEAN : Verify(p, a)
Spec == Init /\ [][Next]_vars
NoOversubscription == used <= 1
CorrectUsage == used = Cardinality({p \in Ids : pkg[p] \in Occupies})
UpgradeProven == \A p \in Ids : pkg[p] = "verified" => p \in proven
=============================================================================
