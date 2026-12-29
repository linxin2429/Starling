--------------------------- MODULE ConnectionSlots ---------------------------
\* p4-quota.md §7、§10.1、§17。对应 services/connector/internal/biz/tenantquota（设计阶段）。
\* 两节点各一条连接，共一个名额。正常申请不能超发。Valkey 持续可用时退出节点不再占用名额。
\* 合并后的单次脚本视为原子动作，不刻画同节点批大小、续期管线和会话回收的内部步骤。
EXTENDS Naturals, FiniteSets
CONSTANTS Atomic, Reap
VARIABLES live, waiting, used, held, remote, fallback, valkeyReady
slotVars == <<live, waiting, used, held, remote, fallback>>
vars == <<slotVars, valkeyReady>>
Nodes == {1, 2}
Init ==
    /\ valkeyReady = TRUE
    /\ live = Nodes /\ waiting = {} /\ used = {}
    /\ held = {} /\ remote = {} /\ fallback = FALSE
\* 去掉原子判定时，提前按申请时的快照看到空名额。
Request(n) ==
    /\ n \in live \ (used \cup waiting \cup held)
    /\ Atomic \/ remote = {}
    /\ waiting' = waiting \cup {n}
    /\ UNCHANGED <<live, used, held, remote, fallback>>
Grant(n) ==
    /\ valkeyReady /\ n \in waiting /\ (~Atomic \/ remote \ {n} = {})
    /\ waiting' = waiting \ {n} /\ used' = used \cup {n}
    /\ held' = held \cup {n} /\ remote' = remote \cup {n}
    /\ UNCHANGED <<live, fallback>>
Abort(n) ==
    /\ n \in waiting /\ waiting' = waiting \ {n}
    /\ UNCHANGED <<live, used, held, remote, fallback>>
\* 超时未执行，或已批准但响应丢失。满额接管等价于本地先增加，之后同步。
Bypass(n, applied) ==
    /\ n \in waiting /\ (~applied \/ (valkeyReady /\ remote \ {n} = {}))
    /\ waiting' = waiting \ {n} /\ used' = used \cup {n}
    /\ remote' = IF applied THEN remote \cup {n} ELSE remote
    /\ fallback' = TRUE
    /\ UNCHANGED <<live, held>>
Close(n) ==
    /\ n \in used /\ used' = used \ {n}
    /\ UNCHANGED <<live, waiting, held, remote, fallback>>
Reuse(n) ==
    /\ n \in held \ used /\ used' = used \cup {n}
    /\ UNCHANGED <<live, waiting, held, remote, fallback>>
Refresh(n) ==
    /\ valkeyReady /\ n \in live \ waiting
    /\ remote' = (remote \ {n}) \cup (used \intersect {n})
    /\ held' = (held \ {n}) \cup (used \intersect {n})
    /\ UNCHANGED <<live, waiting, used, fallback>>
Crash(n) ==
    /\ n \in live /\ live' = live \ {n} /\ used' = used \ {n}
    /\ waiting' = waiting \ {n} /\ held' = held \ {n}
    /\ UNCHANGED <<remote, fallback>>
\* remote 只算仍然有效的字段。自然到期后不再占名额，不要求另有新连接触发物理删除。
Expire(n) ==
    /\ valkeyReady /\ Reap /\ n \in remote \ live /\ remote' = remote \ {n}
    /\ UNCHANGED <<live, waiting, used, held, fallback>>
SlotStep == \E n \in Nodes :
    \/ Request(n) \/ Grant(n) \/ Abort(n) \/ Close(n) \/ Reuse(n)
    \/ Refresh(n) \/ Crash(n) \/ Expire(n)
    \/ \E flag \in BOOLEAN : Bypass(n, flag)
Next ==
    \/ SlotStep /\ UNCHANGED valkeyReady
    \/ valkeyReady' = ~valkeyReady /\ UNCHANGED slotVars
Spec == Init /\ [][Next]_vars /\ \A n \in Nodes : WF_slotVars(Expire(n))
NormalAdmission == ~fallback => Cardinality(used) <= 1
Reclaim == (<>[]valkeyReady) => (\A n \in Nodes : (n \notin live) ~> (n \notin remote))
=============================================================================
