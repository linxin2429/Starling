----------------------------- MODULE ProductCache -----------------------------
\* product.md §6.3，ADR-0033。pkg/productclient/cache.go 的 fetch、store、failed、observe。
\* 一个产品键、一个副本、一条合并的在途回源。主库单调前进，已观测表不淘汰该键。
\* 目标：已见广播后，晚返回的旧快照和创建前的不存在结果都不能写回。
EXTENDS Integers
CONSTANTS CheckVersion, CheckMissing
Empty == -1
Missing == 0
VARIABLES db, observed, cache, read, attempt
vars == <<db, observed, cache, read, attempt>>

Init ==
    /\ db = Missing /\ observed = 0
    /\ cache = Empty /\ read = Empty /\ attempt = 0

Publish ==
    /\ db < 4
    /\ db' = db + 1
    /\ UNCHANGED <<observed, cache, read, attempt>>

\* 允许旧广播晚到、重复或不送达。只要已观测值不升高就没有副作用。
Observe(v) ==
    /\ v > observed
    /\ observed' = v
    /\ cache' = IF cache < v THEN Empty ELSE cache
    /\ UNCHANGED <<db, read, attempt>>

Begin ==
    /\ read = Empty
    /\ read' = db /\ attempt' = 1
    /\ UNCHANGED <<db, observed, cache>>

Finish ==
    /\ read # Empty
    /\ UNCHANGED <<db, observed>>
    /\ IF read = Missing
         THEN /\ read' = Empty /\ attempt' = 0
              /\ cache' = IF CheckMissing /\ observed > 0 THEN Empty ELSE Missing
       ELSE IF CheckVersion /\ read < observed
         THEN /\ UNCHANGED cache
              /\ IF attempt = 3
                   THEN read' = Empty /\ attempt' = 0
                   ELSE read' = db /\ attempt' = attempt + 1
         ELSE /\ cache' = read
              /\ read' = Empty /\ attempt' = 0

Expire == cache' = Empty /\ UNCHANGED <<db, observed, read, attempt>>
Timeout == read' = Empty /\ attempt' = 0 /\ UNCHANGED <<db, observed, cache>>
Restart ==
    /\ observed' = 0 /\ cache' = Empty /\ read' = Empty /\ attempt' = 0
    /\ UNCHANGED db

Next ==
    \/ Publish \/ (\E v \in 1..db : Observe(v))
    \/ Begin \/ Finish \/ Expire \/ Timeout \/ Restart
Spec == Init /\ [][Next]_vars
NoOldFill == cache > 0 => cache >= observed
NoNegativeFill == observed > 0 => cache # Missing
=============================================================================
