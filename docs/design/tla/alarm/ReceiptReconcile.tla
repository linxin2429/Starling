------------------------- MODULE ReceiptReconcile -------------------------
\* notify §6.8、7.4、17.2，alarm §6.7，services/notify/internal/biz/dispatch/progress.go、
\* services/alarm/internal/biz/delivery.go。两个可查证目标，略去供应商协议、跨账号和争议。
\* 旧尝试不借用新上界，迟到事件不回退事实，未取得回证的尝试在观察期后也须封账。
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS PerAttempt, CompareRevision, Sweep
Targets == {1, 2}
\* 时钟刻度依次为首发、第二次合法发送、发送过期、各自 24 h、71 h、各自 72 h。
Deadline(i) == 5 + i
VARIABLES time, status, observing, query, versions, applied, late, available
vars == <<time, status, observing, query, versions, applied, late, available>>

Snapshot(s, o) ==
    [targets |-> s, receiptPending |-> Cardinality(o),
     until |-> IF s[2] = "rejected" THEN Deadline(1) ELSE Deadline(2)]

Init ==
    /\ time = 0 /\ status = <<"accepted", "rejected">> /\ observing = {1}
    /\ query = {} /\ versions = <<Snapshot(status, observing)>> /\ applied = 0 /\ late = FALSE
    /\ available = TRUE
\* 通知库与处理副本可无限期不可用。时钟和来源消费独立推进，故障不推迟原观察截止。
Toggle ==
    /\ available' = ~available /\ query' = {}
    /\ UNCHANGED <<time, status, observing, versions, applied, late>>
Clock ==
    /\ time < 7 /\ time' = time + 1
    /\ UNCHANGED <<status, observing, query, versions, applied, late, available>>

Publish(s, o) ==
    /\ available /\ UNCHANGED available
    /\ status' = s /\ observing' = o
    /\ versions' = Append(versions, Snapshot(s, o))
    /\ UNCHANGED <<time, applied>>

\* 第二个目标有明确未受理依据，补偿成功。第一个目标不得重发或丢掉其原查证期。
Retry ==
    /\ time = 1 /\ status[2] = "rejected"
    /\ Publish([status EXCEPT ![2] = "accepted"], observing \cup {2})
    /\ UNCHANGED <<query, late>>
Timeout(i) ==
    /\ time >= 2 + i /\ status[i] = "accepted"
    /\ Publish([status EXCEPT ![i] = "unknown"], observing)
    /\ UNCHANGED <<query, late>>

CanQuery(i) == time < (IF PerAttempt THEN Deadline(i) ELSE versions[Len(versions)].until)
StartQuery(i) ==
    /\ available /\ UNCHANGED available
    /\ i \in observing /\ CanQuery(i)
    /\ query' = query \cup {i}
    /\ UNCHANGED <<time, status, observing, versions, applied, late>>
Crash ==
    /\ query # {} /\ query' = {}
    /\ UNCHANGED <<time, status, observing, versions, applied, late, available>>
Evidence(i) ==
    /\ i \in query \cap observing /\ CanQuery(i)
    /\ \E answer \in {"delivered", "failed"} :
          Publish([status EXCEPT ![i] = answer], observing \ {i})
    /\ query' = query \ {i} /\ late' = (late \/ time >= Deadline(i))
Close(i) ==
    /\ Sweep /\ i \in observing /\ time >= Deadline(i)
    /\ Publish([status EXCEPT ![i] = "unknown"], observing \ {i})
    /\ query' = query \ {i} /\ UNCHANGED late

\* 任一历史快照可重投。来源按修订取整份结果，权威查询等价于取当前末项。
Receive ==
    /\ \E rev \in DOMAIN versions :
          /\ (~CompareRevision \/ rev > applied)
          /\ applied' = rev
    /\ UNCHANGED <<time, status, observing, query, versions, late, available>>
Next == Clock \/ Retry \/ Crash \/ Receive \/ Toggle
        \/ (\E i \in Targets : Timeout(i) \/ StartQuery(i) \/ Evidence(i) \/ Close(i))
Spec == Init /\ [][Next]_vars /\ (\A i \in Targets : WF_vars(Close(i)))
NoLateEvidence == ~late
NoResultRollback == [][applied' >= applied]_vars
\* 故障可以反复发生。处理条件最终持续可用时，已到期的本地收尾才能保证完成。
Finalized == (<>[]available) => ((time = 7) ~> (versions[Len(versions)].receiptPending = 0))
=============================================================================
