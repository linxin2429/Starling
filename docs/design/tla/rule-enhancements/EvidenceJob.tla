--------------------------- MODULE EvidenceJob ---------------------------
\* rule-authoring.md §2、6、7，rule-control.md §3。拟扩展 services/rule/internal/biz/catalog。
\* 两片材料，两次领取。旧 worker 可在新提交、取消或授权失效后才返回。
\* 抽象任务所有者行上的取消与换代。省略授权租约传播、内容脱敏、分片游标内部计算。
EXTENDS Naturals
CONSTANT Fault
Parts == {1,2}
VARIABLES epoch, work, stored, canceled, visible, liveWrites, bad
vars == <<epoch, work, stored, canceled, visible, liveWrites, bad>>

Init ==
    /\ epoch = 1 /\ work = {} /\ stored = {}
    /\ canceled = FALSE /\ visible = 0 /\ liveWrites = 0 /\ bad = FALSE

Start(i) ==
    /\ ~canceled /\ visible = 0
    /\ work' = work \cup {<<epoch,i>>}
    /\ UNCHANGED <<epoch, stored, canceled, visible, liveWrites, bad>>

\* 成功前退出丢失本地工作；提交后超时仍可按同片重试。
Crash ==
    /\ work' = {}
    /\ UNCHANGED <<epoch, stored, canceled, visible, liveWrites, bad>>

Return(e,i) ==
    /\ <<e,i>> \in work /\ visible = 0
    /\ (e = epoch /\ ~canceled) \/ Fault = "stale"
    /\ stored' = stored \cup {i}
    /\ bad' = (bad \/ canceled \/ e # epoch)
    /\ liveWrites' = IF Fault = "live" THEN 1 ELSE 0
    /\ UNCHANGED <<work, epoch, canceled, visible>>

Replace ==
    /\ ~canceled /\ epoch = 1 /\ visible = 0
    /\ epoch' = 2 /\ stored' = {}
    /\ UNCHANGED <<work, canceled, visible, liveWrites, bad>>

Stop ==
    /\ canceled' = TRUE /\ visible' = 0
    /\ UNCHANGED <<epoch, work, stored, liveWrites, bad>>

Publish ==
    /\ visible = 0 /\ ~canceled /\ Fault # "lost"
    /\ stored = Parts \/ (Fault = "partial" /\ stored # {})
    /\ visible' = epoch
    /\ UNCHANGED <<epoch, work, stored, canceled, liveWrites, bad>>

Next == Stop \/ Publish \/ Replace \/ Crash
        \/ \E i \in Parts : Start(i) \/ \E e \in 1..2 : Return(e,i)
Spec == Init /\ [][Next]_vars /\ WF_vars(Publish)
TypeOK ==
    /\ epoch \in 1..2 /\ stored \subseteq Parts /\ work \subseteq ((1..2) \X Parts)
    /\ canceled \in BOOLEAN /\ visible \in 0..2 /\ liveWrites \in 0..1 /\ bad \in BOOLEAN
Isolated == ~bad /\ liveWrites = 0 /\ (visible > 0 => ~canceled /\ visible = epoch /\ stored = Parts)
Published == \A e \in 1..2 : (epoch = e /\ stored = Parts) ~> (visible = e \/ canceled \/ epoch # e)
=============================================================================
