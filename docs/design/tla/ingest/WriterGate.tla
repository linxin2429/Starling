------------------------------- MODULE WriterGate ---------------------------
(***************************************************************************)
(* data §6.2、§7.1。实现 services/data/internal/biz/circuit/{breaker,gate}.go。 *)
(* 任一依赖打开时暂停拉取。读探测不能替代恢复期三次实写。                 *)
(* 初始 TDengine 不可用。运行中连续三次失败归并为一次 Trip。              *)
(* 另一个原因代表补偿或 product，省略探测退避时间和在途批次续期。          *)
(***************************************************************************)
EXTENDS Naturals
CONSTANTS CombineReasons, RequireWrites
VARIABLES td, probes, writes, other, paused
vars == <<td, probes, writes, other, paused>>
Init == td = "open" /\ probes = 0 /\ writes = 0 /\ other = FALSE /\ paused = TRUE
Trip ==
    /\ td # "open" /\ td' = "open" /\ probes' = 0 /\ writes' = 0
    /\ paused' = TRUE /\ UNCHANGED other
Probe ==
    /\ td = "open" /\ probes' \in {0, probes + 1}
    /\ td' = IF probes' < 2 THEN "open" ELSE IF RequireWrites THEN "recovering" ELSE "closed"
    /\ paused' = (td' = "open" \/ (CombineReasons /\ other))
    /\ UNCHANGED <<writes, other>>
WriteOK ==
    /\ td = "recovering" /\ ~paused /\ writes' = writes + 1
    /\ td' = IF writes' = 3 THEN "closed" ELSE "recovering"
    /\ UNCHANGED <<probes, other, paused>>
Dependency ==
    /\ other' = ~other /\ paused' = (other' \/ (CombineReasons /\ td = "open"))
    /\ UNCHANGED <<td, probes, writes>>
Spec == Init /\ [][Trip \/ Probe \/ WriteOK \/ Dependency]_vars
AllReasons == paused = (td = "open" \/ other)
ActualWrites == td = "closed" => writes = 3
=============================================================================
