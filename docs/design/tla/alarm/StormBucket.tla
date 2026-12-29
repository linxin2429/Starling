--------------------------- MODULE StormBucket -----------------------------
\* alarm §6.4～6.6、7.3，services/alarm/internal/biz/{dispatch,suppression}.go。
\* 同桶两条升级候选，第一条已入桶。略去千人分页、未知父级的限时复核和下一桶的处理。
\* 封桶后成员不变，提交请求时必须按当前资格过滤，已发成员不会因重试再次生成请求。
EXTENDS Naturals
CONSTANTS CheckSeal, CheckControls
Members == {1, 2}
VARIABLES joined, sealed, snapshot, silence, parent, acked, selected, sent, held, complete, ineligible
durable == <<joined, sealed, snapshot, silence, parent, acked, sent, held, complete, ineligible>>
vars == <<durable, selected>>

Eligible == joined \ (acked \cup (IF silence = "muted" THEN {1} ELSE {})
                            \cup (IF parent THEN {2} ELSE {}))
Init ==
    /\ joined = {1} /\ sealed = FALSE /\ snapshot = {}
    /\ silence = "scheduled" /\ parent = FALSE /\ acked = {}
    /\ selected = {} /\ sent = {} /\ held = {} /\ complete = FALSE /\ ineligible = {}

Join ==
    /\ (~CheckSeal \/ ~sealed)
    /\ joined' = joined \cup {2}
    /\ UNCHANGED <<sealed, snapshot, silence, parent, acked, selected, sent, held, complete, ineligible>>

Seal ==
    /\ ~sealed /\ snapshot' = joined /\ sealed' = TRUE
    /\ UNCHANGED <<joined, silence, parent, acked, selected, sent, held, complete, ineligible>>

Controls ==
    /\ \/ /\ silence = "scheduled" /\ silence' \in {"muted", "revoked"} /\ UNCHANGED <<parent, acked>>
       \/ /\ silence = "muted" /\ silence' \in {"expired", "revoked"} /\ UNCHANGED <<parent, acked>>
       \/ /\ parent' = ~parent /\ UNCHANGED <<silence, acked>>
       \/ /\ \E i \in Members : acked' = acked \cup {i}
          /\ UNCHANGED <<silence, parent>>
    /\ UNCHANGED <<joined, sealed, snapshot, selected, sent, held, complete, ineligible>>

\* 提交前可能静默、出现父告警或有人接手。原桶完成只说明每项都有去向，受阻者可单独复查。
Pending == IF complete THEN held ELSE joined
Select ==
    /\ sealed /\ Pending # {}
    /\ selected' = {Pending \cap Eligible} /\ UNCHANGED durable
Crash == selected # {} /\ selected' = {} /\ UNCHANGED durable
Submit ==
    /\ \E frozen \in selected :
        LET request == IF CheckControls THEN Pending \cap Eligible ELSE frozen IN
        /\ sent' = sent \cup request
        /\ held' = Pending \ (request \cup acked)
        /\ ineligible' = ineligible \cup (request \ Eligible) \cup (request \cap sent)
    /\ complete' = TRUE /\ selected' = {}
    /\ UNCHANGED <<joined, sealed, snapshot, silence, parent, acked>>

Next == Join \/ Seal \/ Controls \/ Select \/ Crash \/ Submit
Spec == Init /\ [][Next]_vars

ClosedMembership == sealed => joined = snapshot
CurrentEligibility == ineligible = {} /\ sent \cap held = {}
=============================================================================
