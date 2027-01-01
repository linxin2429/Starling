------------------------------ MODULE Settle ------------------------------
\* telemetry-log §5.2，规则服务的到期结算与普通观测。
\* 一个分区、一台设备，最多三条上报，各自进入 EVENTS 或原始日志。原始日志经处理器进入标准化日志。
\* 普通观测按允许乱序时长为 0 的规则表示，处理时立即参与判断。省略窗口内容和规则状态的版本。
\* read 与 held 在持有者内存中，com 是已提交的位置。持有者最多退出一次，接管者从 com 重新读取。
\* 求值结果随规则状态提交，重复求值不改变结论，因此 done 不随退出回退。
EXTENDS Naturals
CONSTANTS Both, Raw, Hold, Queue, Mark, Limit
VARIABLES tail, std, read, held, tries, com, done, gap, cut, st, due, jump, faults
vars == <<tail, std, read, held, tries, com, done, gap, cut, st, due, jump, faults>>
mem == <<read, held, tries>>
end == <<cut, st, due>>
Src == {"events","log"}
Zero == [s \in Src |-> 0]
Empty == [s \in Src |-> {}]
Init ==
    /\ tail = Zero /\ std = 0 /\ read = Zero /\ held = Empty /\ tries = Zero /\ com = Zero
    /\ done = Empty /\ gap = Empty /\ cut = Zero /\ st = "wait" /\ due = Zero /\ jump = FALSE /\ faults = 0
Report(s) ==
    /\ tail["events"]+tail["log"] < 3 /\ tail' = [tail EXCEPT ![s] = @+1]
    /\ UNCHANGED <<std, mem, com, done, gap, end, jump, faults>>
Normalize ==
    /\ std < tail["log"] /\ std' = std+1
    /\ UNCHANGED <<tail, mem, com, done, gap, end, jump, faults>>
\* 前面的观测还没有结论时求值，规则会按错误的先后更新状态。
Evaluate(s, n) ==
    /\ done' = [done EXCEPT ![s] = @ \cup {n}]
    /\ jump' = (jump \/ ~(1..n-1 \subseteq done[s] \cup gap[s]))
\* 单条失败时留在内存中重试。同设备还有保留的观测时，后续观测排在它后面，不能先参与判断。最多保留两条，达到后不再读取。
Process(s) ==
    /\ read[s] < (IF s = "log" THEN std ELSE tail[s]) /\ read' = [read EXCEPT ![s] = @+1]
    /\ LET n == read[s]+1 IN
       \/ /\ held[s] # {n-2, n-1}
          /\ held' = [held EXCEPT ![s] = @ \cup {n}] /\ UNCHANGED <<done, jump>>
       \/ /\ held[s] = {} \/ ~Queue
          /\ Evaluate(s, n) /\ UNCHANGED held
    /\ UNCHANGED <<tail, std, tries, com, gap, end, faults>>
First(s) == CHOOSE n \in held[s] : \A m \in held[s] : n <= m
\* 从最早的一条开始重试。两次都失败后放弃，先登记缺口再移出内存。Limit 为假时次数用尽后重新计数。
Retry(s) ==
    /\ held[s] # {}
    /\ LET n == First(s) IN
       \/ /\ Evaluate(s, n) /\ held' = [held EXCEPT ![s] = @ \ {n}] /\ tries' = [tries EXCEPT ![s] = 0]
          /\ UNCHANGED gap
       \/ /\ tries[s] < 2 /\ tries' = [tries EXCEPT ![s] = @+1] /\ UNCHANGED <<held, done, gap, jump>>
       \/ /\ tries[s] = 2 /\ UNCHANGED <<done, jump>>
          /\ IF Limit
             THEN /\ held' = [held EXCEPT ![s] = @ \ {n}] /\ tries' = [tries EXCEPT ![s] = 0]
                  /\ gap' = IF Mark THEN [gap EXCEPT ![s] = @ \cup {n}] ELSE gap
             ELSE tries' = [tries EXCEPT ![s] = 1] /\ UNCHANGED <<held, gap>>
    /\ UNCHANGED <<tail, std, read, com, end, faults>>
\* 位置停在最早保留的观测之前。
Commit(s) ==
    /\ LET to == IF Hold /\ held[s] # {} THEN First(s)-1 ELSE read[s] IN
       com[s] < to /\ com' = [com EXCEPT ![s] = to]
    /\ UNCHANGED <<tail, std, mem, done, gap, end, jump, faults>>
Crash ==
    /\ faults = 0 /\ faults' = 1 /\ read' = com /\ held' = Empty /\ tries' = Zero
    /\ UNCHANGED <<tail, std, com, done, gap, end, jump>>
\* due 记录到期前已经进入平台的上报，截点逐个来源读取，两次读取之间可以有新上报。
Expire ==
    /\ st = "wait" /\ st' = "first" /\ due' = tail /\ cut' = [cut EXCEPT !["events"] = tail["events"]]
    /\ UNCHANGED <<tail, std, mem, com, done, gap, jump, faults>>
Second ==
    /\ st = "first" /\ st' = "cut"
    /\ cut' = [cut EXCEPT !["log"] = IF ~Both THEN 0 ELSE IF Raw THEN tail["log"] ELSE std]
    /\ UNCHANGED <<tail, std, mem, com, done, gap, due, jump, faults>>
\* 跨越缺口就重新计时，不再等原来的截点（rule-gap/WindowGap）。
Settle ==
    /\ st = "cut" /\ (gap # Empty \/ \A s \in Src : com[s] >= cut[s])
    /\ st' = IF gap = Empty THEN "settled" ELSE "restarted"
    /\ UNCHANGED <<tail, std, mem, com, done, gap, cut, due, jump, faults>>
Next == Normalize \/ Expire \/ Second \/ Settle \/ Crash
        \/ \E s \in Src : Report(s) \/ Process(s) \/ Retry(s) \/ Commit(s)
Spec == Init /\ [][Next]_vars /\ WF_vars(Normalize) /\ WF_vars(Second) /\ WF_vars(Settle)
        /\ \A s \in Src : WF_vars(Process(s)) /\ WF_vars(Retry(s)) /\ WF_vars(Commit(s))
\* 按缺报结算时，到期前已进入平台的上报都已参与判断。
Whole == st = "settled" => \A s \in Src : 1..due[s] \subseteq done[s]
\* 同一来源中，后面的观测不会越过前面还没有结论的观测参与判断。
Ordered == ~jump
\* 截点固定后最终结算或重新计时。
Ends == (st = "cut") ~> (st \in {"settled","restarted"})
=============================================================================
