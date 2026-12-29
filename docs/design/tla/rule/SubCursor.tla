------------------------------ MODULE SubCursor ---------------------------
\* rule-sink.md §9.2、9.3、10.2。services/rule/internal/biz/subscription/{progress,lease,receipt}.go。
\* 两个位置可乱序确认，旧领取者不能在撤权或重领后推进。缺口不会自动成为成功。
\* 单组，W=2，每个位置至多发两份不同回执，单次 ACL 换代及一次显式跳过首位。
EXTENDS Naturals
CONSTANT Fault
Positions == {1, 2}
None == [p \in Positions |-> 0]
VARIABLES anchor, issued, committed, acked, lease, serial, gaps, acl, stale
vars == <<anchor, issued, committed, acked, lease, serial, gaps, acl, stale>>

Init ==
    /\ anchor = 0 /\ issued = 0 /\ committed = 0 /\ acked = {}
    /\ lease = None /\ serial = None /\ gaps = {} /\ acl = 1 /\ stale = FALSE

Claim(p) ==
    /\ p > anchor /\ p <= issued + 1
    /\ p \notin acked /\ lease[p] = 0 /\ serial[p] < 2
    /\ (1..p) \cap gaps = {}
    /\ serial' = [serial EXCEPT ![p] = @ + 1]
    /\ lease' = [lease EXCEPT ![p] = serial'[p]]
    /\ issued' = IF issued < p THEN p ELSE issued
    /\ UNCHANGED <<anchor, committed, acked, gaps, acl, stale>>

Expire(p) ==
    /\ lease[p] # 0
    /\ lease' = [lease EXCEPT ![p] = 0]
    /\ UNCHANGED <<anchor, issued, committed, acked, serial, gaps, acl, stale>>

ReplaceACL ==
    /\ acl = 1 /\ acl' = 2
    /\ lease' = None
    /\ UNCHANGED <<anchor, issued, committed, acked, serial, gaps, stale>>

Remove(p) ==
    /\ p > anchor /\ p \notin acked
    /\ gaps' = gaps \cup {p}
    /\ lease' = [lease EXCEPT ![p] = 0]
    /\ UNCHANGED <<anchor, issued, committed, acked, serial, acl, stale>>

\* GAP 经授权处置，位置 1 成为新锚点。授权暂停和显式恢复的间隔省略。
Seek ==
    /\ anchor = 0 /\ 1 \in gaps
    /\ anchor' = 1 /\ committed' = 1 /\ issued' = 1 /\ acked' = {}
    /\ lease' = None /\ gaps' = gaps \ {1}
    /\ UNCHANGED <<serial, acl, stale>>

Prefix(done) == IF 1 > anchor /\ 1 \notin done THEN 0 ELSE IF 2 \in done THEN 2 ELSE 1

\* token 从已签发的所有回执中选择，包含已超时、失效、跨代及结果不明后的重试。
Ack(p, token) ==
    /\ lease[p] # 0 /\ (token = lease[p] \/ Fault = "oldToken")
    /\ acked' = acked \cup {p}
    /\ stale' = (stale \/ token # lease[p])
    /\ committed' = IF Fault = "cumulative" THEN p ELSE Prefix(acked')
    /\ lease' = [lease EXCEPT ![p] = 0]
    /\ UNCHANGED <<anchor, issued, serial, gaps, acl>>

Next ==
    \/ ReplaceACL \/ Seek
    \/ \E p \in Positions :
        \/ Claim(p) \/ Expire(p) \/ Remove(p)
        \/ \E t \in 1..serial[p] : Ack(p, t)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ anchor \in 0..1 /\ committed \in 0..2 /\ issued \in 0..2
    /\ acked \subseteq Positions /\ gaps \subseteq Positions
    /\ lease \in [Positions -> 0..2] /\ serial \in [Positions -> 0..2]
    /\ acl \in {1, 2} /\ stale \in BOOLEAN
ContinuousPrefix ==
    /\ anchor <= committed /\ committed <= issued /\ issued <= 2
    /\ ((anchor + 1)..committed) \subseteq acked
    /\ (committed + 1) \notin acked
    /\ acked \cap gaps = {}
OnlyCurrentReceipt == ~stale
=============================================================================
