------------------------------- MODULE RuleWrite -----------------------------
(***************************************************************************)
(* p3-integration §6.2～6.3。实现 services/command/internal/biz/rule_write.go *)
(* 及 services/command/internal/data/rule_repo.go。                        *)
(* 同一规则指令一旦有未明尝试，不能再自动派发。确证未写可重试。          *)
(* 最多两次写出代次，省略人工补偿、设备端 QoS 重传、业务回证与权限检查。  *)
(***************************************************************************)
EXTENDS Naturals
CONSTANT BlockUnknown
VARIABLES mode, gen, attempt, effects
vars == <<mode, gen, attempt, effects>>
Init == mode = "ready" /\ gen = 0 /\ attempt = "none" /\ effects = 0
Claim ==
    /\ mode = "ready" /\ gen < 2
    /\ mode' = "sending" /\ gen' = gen + 1
    /\ attempt' = "claimed" /\ UNCHANGED effects
Rejected ==
    /\ mode = "sending" /\ attempt = "claimed"
    /\ mode' = "ready" /\ attempt' = "none" /\ UNCHANGED <<effects, gen>>
Send ==
    /\ mode = "sending" /\ attempt = "claimed"
    /\ effects' \in {effects, effects + 1} /\ attempt' = "sent"
    /\ UNCHANGED <<mode, gen>>
Resolve ==
    /\ mode = "sending"
    /\ mode' = IF BlockUnknown THEN "unknown" ELSE "ready"
    /\ attempt' = "none" /\ UNCHANGED <<effects, gen>>
Written ==
    /\ (mode = "unknown" \/ attempt = "sent") /\ effects > 0
    /\ mode' = "written" /\ attempt' = "none" /\ UNCHANGED <<effects, gen>>
Next == Claim \/ Rejected \/ Send \/ Resolve \/ Written
Spec == Init /\ [][Next]_vars
NoAutomaticDuplicate == effects <= 1
=============================================================================
