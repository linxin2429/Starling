------------------------------ MODULE BatchGuard ------------------------------
\* p3-ingest §3.3、6.2，services/processor/internal/{biz/ingest,data/plan_session}.go。
\* 两个分区，第一分区有两条，第二分区有一条。收到的原批最多再重投一次。
\* 校验和回收可以与本批任一项交错，旧版逐条读取者或其他副本可以推进处理。
\* 只关注本批的授权。计划字节、并发竞选、迟到重建与清理见 PlanRetirement。
EXTENDS Naturals
CONSTANTS Separate, Recheck, Fresh, Wake
VARIABLES round, live, saved, stage, bad
vars == <<round, live, saved, stage, bad>>
Parts == {1, 2}
Items == {1, 2, 3}
Part(i) == IF i = 3 THEN 2 ELSE 1
Key(i) == IF Separate THEN Part(i) ELSE 1
Init ==
    /\ round = 1 /\ live = [p \in Parts |-> 0]
    /\ saved = [p \in Parts |-> <<0,0,0>>]
    /\ stage = [i \in Items |-> "wait"] /\ bad = {}

\* 一次取得当前边界或一次查证失败。失败必须唤醒同键全部等候者。
Read(p) ==
    /\ saved[p][1] = 0 /\ \E i \in Items : Key(i) = p /\ stage[i] = "wait"
    /\ \E v \in {<<round, p, live[p]>>, <<3,0,0>>} : saved' = [saved EXCEPT ![p] = v]
    /\ UNCHANGED <<round, live, stage, bad>>
Open(i) ==
    LET s == saved[Key(i)] IN
    /\ stage[i] = "wait" /\ s[1] # 0 /\ (s[1] # 3 \/ Wake)
    /\ stage' = [stage EXCEPT ![i] = IF s[1] = 3 THEN "retry" ELSE "selected"]
    /\ bad' = IF s[1] = 3 THEN bad ELSE
                bad \cup (IF s[1] # round THEN {"round"} ELSE {})
                    \cup (IF s[2] # Part(i) THEN {"key"} ELSE {})
    /\ UNCHANGED <<round, live, saved>>
Advance(p) ==
    /\ live[p] = 0 /\ live' = [live EXCEPT ![p] = 1]
    /\ UNCHANGED <<round, saved, stage, bad>>
\* 结果未知（包括校验已写但确认丢失）与未写都只能重投。旧授权不能跨批。
Check(i) ==
    LET same == saved[Key(i)][3] = live[Key(i)] IN
    /\ stage[i] = "selected"
    /\ \E r \in IF same \/ ~Recheck THEN {"retry", "verified"} ELSE {"retry"} :
        /\ stage' = [stage EXCEPT ![i] = r]
        /\ bad' = IF r = "verified" /\ ~same THEN bad \cup {"stale"} ELSE bad
    /\ UNCHANGED <<round, live, saved>>
Finish(i) ==
    /\ stage[i] = "verified"
    /\ stage' = [stage EXCEPT ![i] = "sent"]
    /\ UNCHANGED <<round, live, saved, bad>>
Settled == \A i \in Items : stage[i] \in {"sent", "retry"}
Retry ==
    /\ round = 1 /\ round' = 2
    /\ saved' = IF Fresh THEN [p \in Parts |-> <<0,0,0>>] ELSE saved
    /\ stage' = [i \in Items |-> "wait"]
    /\ UNCHANGED <<live, bad>>
Step == (\E p \in Parts : Read(p)) \/ (\E i \in Items : Open(i) \/ Check(i) \/ Finish(i))
Next == Step \/ Retry \/ (\E p \in Parts : Advance(p))
Spec == Init /\ [][Next]_vars /\ WF_vars(Step)
PartitionOnly == "key" \notin bad
NewRead == "round" \notin bad
Confirmed == "stale" \notin bad
Released == <>[]Settled
=============================================================================
