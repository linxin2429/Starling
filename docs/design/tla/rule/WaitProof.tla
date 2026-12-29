----------------------------- MODULE WaitProof ----------------------------
\* rule.md §6.6、7.3，rule-runtime.md §6～7，p3-scheduler.md §3、7.2。
\* 代码 services/rule/internal/biz/workflow/timers.go、pkg/ruleengine/window.go。
\* 触发与恢复都要有当前代的到期证据，并先处理同刻已提交的有效中断。
\* 一个对象两代，合并时刻与摘要的校验。忽略跨设备、持续期间中间样本和历史淘汰。
EXTENDS Naturals
CONSTANT Fault
Generations == {1, 2}
VARIABLES gen, waiting, active, fired, known, notices, evidence, point, invalid

vars == <<gen, waiting, active, fired, known, notices, evidence, point, invalid>>
Init ==
    /\ gen = 1 /\ waiting = TRUE /\ active = FALSE
    /\ fired = {} /\ known = {} /\ notices = {} /\ evidence = {}
    /\ point = "absent" /\ invalid = FALSE

\* 各代已发起登记，可因取消前已在途或补投递产生旧代通知。
\* 回包和到期消息可各自丢失。只存储真实回包与已验身份的到期提示。
Reply(g) ==
    /\ known' = known \cup {g}
    /\ UNCHANGED <<gen, waiting, active, fired, notices, evidence, point, invalid>>

Publish(g) ==
    /\ notices' = notices \cup {g}
    /\ UNCHANGED <<gen, waiting, active, fired, known, evidence, point, invalid>>

\* FIRED 记账独立于通知到达。发布成功后，登记方也可能永远收不到消息。
Record(g) ==
    /\ fired' = fired \cup {g}
    /\ UNCHANGED <<gen, waiting, active, known, notices, evidence, point, invalid>>

Verify(g) ==
    /\ g \in fired \/ (g \in notices /\ g \in known) \/ Fault = "clockOnly"
    /\ evidence' = evidence \cup {g}
    /\ UNCHANGED <<gen, waiting, active, fired, known, notices, point, invalid>>

\* 一个与截止同刻的中断样本。恰好 r=C+L 有效，超界则不参与取消。
Observe(p) ==
    /\ waiting /\ point = "absent"
    /\ point' = p
    /\ UNCHANGED <<gen, waiting, active, fired, known, notices, evidence, invalid>>

Cancel ==
    /\ waiting
    /\ waiting' = FALSE
    /\ UNCHANGED <<gen, active, fired, known, notices, evidence, point, invalid>>

\* 旧等待撤销后重新触发，或触发成功后开始恢复等待。
Rearm ==
    /\ ~waiting /\ gen = 1
    /\ waiting' = TRUE /\ gen' = 2 /\ point' = "absent"
    /\ UNCHANGED <<active, fired, known, notices, evidence, invalid>>

Settle(g) ==
    /\ waiting /\ g \in evidence
    /\ g = gen \/ Fault = "stale"
    /\ waiting' = FALSE
    /\ active' = IF point = "onTime" /\ Fault # "deadlineFirst" THEN active ELSE ~active
    /\ invalid' = (invalid \/ g # gen \/ (g \notin fired /\ g \notin (notices \cap known))
                   \/ ((active' # active) # (point # "onTime")))
    /\ UNCHANGED <<gen, fired, known, notices, evidence, point>>

Next ==
    \/ Cancel \/ Rearm
    \/ \E p \in {"onTime", "late"} : Observe(p)
    \/ \E g \in 1..gen : Reply(g) \/ Publish(g) \/ Record(g) \/ Verify(g) \/ Settle(g)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ gen \in Generations /\ waiting \in BOOLEAN /\ active \in BOOLEAN
    /\ fired \subseteq Generations /\ known \subseteq Generations
    /\ notices \subseteq Generations /\ evidence \subseteq Generations
    /\ point \in {"absent", "onTime", "late"} /\ invalid \in BOOLEAN
VerifiedTransition == ~invalid
=============================================================================
