--------------------------- MODULE Announcement ----------------------------
\* notify §6.9、7.5，services/notify/internal/biz/{announcement,announcement_schedule}.go。
\* 一个定向公告，两名用户。已取得双人批准，略去全租户公告、语言选择和 IAM 缓存。
\* 撤回和到期不能被迟到的激活覆盖，原受众和当前人群必须同时允许阅读。
EXTENDS Naturals
CONSTANTS CheckRevision, FreezeAudience
Users == {1, 2}
VARIABLES state, time, members, checked, frozen, read, withdrawn, exposed
vars == <<state, time, members, checked, frozen, read, withdrawn, exposed>>

Init ==
    /\ state = "scheduled" /\ time = 0 /\ members = {1}
    /\ checked = {} /\ frozen = {} /\ read = {}
    /\ withdrawn = FALSE /\ exposed = FALSE
Tick ==
    /\ time < 2 /\ time' = time + 1
    /\ UNCHANGED <<state, members, checked, frozen, read, withdrawn, exposed>>
ChangeMembership ==
    /\ members' \in SUBSET Users
    /\ UNCHANGED <<state, time, checked, frozen, read, withdrawn, exposed>>
Check ==
    /\ time = 1 /\ state = "scheduled" /\ members # {}
    /\ checked' = members
    /\ UNCHANGED <<time, state, members, frozen, read, withdrawn, exposed>>
Crash ==
    /\ checked # {} /\ checked' = {}
    /\ UNCHANGED <<time, state, members, frozen, read, withdrawn, exposed>>
Activate ==
    /\ checked # {} /\ time = 1 /\ (~CheckRevision \/ state = "scheduled")
    /\ state' = "visible" /\ frozen' = checked /\ checked' = {}
    /\ UNCHANGED <<time, members, read, withdrawn, exposed>>
Withdraw ==
    /\ state' = "withdrawn" /\ withdrawn' = TRUE
    /\ UNCHANGED <<time, members, checked, frozen, read, exposed>>
Read(u) ==
    /\ state = "visible" /\ time = 1 /\ u \in members
    /\ (~FreezeAudience \/ u \in frozen)
    /\ read' = read \cup {u}
    /\ exposed' = (exposed \/ u \notin frozen \/ withdrawn)
    /\ UNCHANGED <<state, time, members, checked, frozen, withdrawn>>

Next == Tick \/ ChangeMembership \/ Check \/ Crash \/ Activate \/ Withdraw \/ (\E u \in Users : Read(u))
Spec == Init /\ [][Next]_vars
WithdrawalWins == withdrawn => state # "visible"
NoAudienceExpansion == ~exposed
=============================================================================
