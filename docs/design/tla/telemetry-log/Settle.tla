------------------------------ MODULE Settle ------------------------------
\* telemetry-log §5.2，规则服务的到期结算与普通观测。
\* 一个分区、一台设备，最多三条上报，各自进入 EVENTS 或原始日志。原始日志经处理器进入标准化日志。
\* 普通观测按允许乱序时长为 0 的规则表示，处理时立即参与判断。省略窗口内容和规则状态的版本。
EXTENDS Naturals
CONSTANTS Both, Raw, Pending, Queue, Deadline
VARIABLES tail, std, pos, open, gap, cut, st, due, jump
vars == <<tail, std, pos, open, gap, cut, st, due, jump>>
Src == {"events","log"}
Init ==
    /\ tail = [s \in Src |-> 0] /\ std = 0 /\ pos = [s \in Src |-> 0] /\ open = {} /\ gap = FALSE
    /\ cut = [s \in Src |-> 0] /\ st = "wait" /\ due = [s \in Src |-> 0] /\ jump = FALSE
Report(s) ==
    /\ tail["events"]+tail["log"] < 3 /\ tail' = [tail EXCEPT ![s] = @+1]
    /\ UNCHANGED <<std, pos, open, gap, cut, st, due, jump>>
Normalize ==
    /\ std < tail["log"] /\ std' = std+1
    /\ UNCHANGED <<tail, pos, open, gap, cut, st, due, jump>>
Before(s, n) == {o \in open : o[1] = s /\ o[2] < n}
\* 单条失败时转存并登记未决，来源位置继续推进。同设备前序未决时，后续观测也转存等待，不能先参与判断。
Process(s) ==
    /\ pos[s] < (IF s = "log" THEN std ELSE tail[s]) /\ pos' = [pos EXCEPT ![s] = @+1]
    /\ LET n == pos[s]+1 IN
       \/ open' = open \cup {<<s, n>>} /\ UNCHANGED jump
       \/ /\ Before(s, n) = {} \/ ~Queue
          /\ jump' = (jump \/ Before(s, n) # {}) /\ UNCHANGED open
    /\ UNCHANGED <<tail, std, gap, cut, st, due>>
\* 前序先有结论。Deadline 为真时，每条未决都在期限内有结论，机制见 Reader。
Resolve ==
    /\ \E o \in open : /\ Before(o[1], o[2]) = {} \/ ~Queue
                       /\ open' = open \ {o}
                       /\ jump' = (jump \/ Before(o[1], o[2]) # {})
    /\ gap' \in {gap, TRUE} /\ UNCHANGED <<tail, std, pos, cut, st, due>>
\* due 记录到期前已经进入平台的上报，截点逐个来源读取，两次读取之间可以有新上报。
Expire ==
    /\ st = "wait" /\ st' = "first" /\ due' = tail /\ cut' = [cut EXCEPT !["events"] = tail["events"]]
    /\ UNCHANGED <<tail, std, pos, open, gap, jump>>
Second ==
    /\ st = "first" /\ st' = "cut"
    /\ cut' = [cut EXCEPT !["log"] = IF ~Both THEN 0 ELSE IF Raw THEN tail["log"] ELSE std]
    /\ UNCHANGED <<tail, std, pos, open, gap, due, jump>>
Within == {o \in open : o[2] <= cut[o[1]]}
Settle ==
    /\ st = "cut" /\ \A s \in Src : pos[s] >= cut[s]
    /\ Within = {} \/ ~Pending
    /\ st' = IF gap THEN "frozen" ELSE "settled"
    /\ UNCHANGED <<tail, std, pos, open, gap, cut, due, jump>>
Next == Normalize \/ Resolve \/ Expire \/ Second \/ Settle \/ \E s \in Src : Report(s) \/ Process(s)
Spec == Init /\ [][Next]_vars /\ WF_vars(Normalize) /\ WF_vars(Deadline /\ Resolve) /\ WF_vars(Second)
        /\ WF_vars(Settle) /\ \A s \in Src : WF_vars(Process(s))
\* 按缺报结算时，到期前已进入平台的上报都已处理。
Whole == st = "settled" => \A s \in Src : pos[s] >= due[s] /\ \A o \in open : o[1] = s => o[2] > due[s]
\* 同一来源中，后面的观测不会越过前面未决的观测参与判断。
Ordered == ~jump
\* 截点固定后最终结算或冻结。
Ends == (st = "cut") ~> (st \in {"settled","frozen"})
=============================================================================
