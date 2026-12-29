--------------------------- MODULE ProductVersions ---------------------------
\* product.md §5.4、§6.2、§6.5、§6.7、§7。services/product/internal/biz/{thing_model_usecase,script_publish,product_usecase}.go。
\* 一个透传产品，聚焦一个可废弃又恢复的标识符。假定删除的设备计数前置检查通过。
\* 目标：发布前版本齐备，台账阻止跨版本类型复用，脚本的事务外检查只适用于同一草稿。
EXTENDS Naturals, Sequences
CONSTANTS KeepHistory, CheckRevision, RequireScript
Values == {"absent", "int", "text"}
VARIABLES product, draft, ledger, models, scriptRev, changed, checks, scripts
vars == <<product, draft, ledger, models, scriptRev, changed, checks, scripts>>

Init ==
    /\ product = "dev"
    /\ draft \in Values /\ ledger = "absent" /\ models = <<>>
    /\ scriptRev = 1 /\ changed = TRUE /\ checks = {} /\ scripts = <<>>

\* 版本文档投影到该标识符，absent 还可表示只含事件的版本。
EditModel ==
    /\ draft' \in Values
    /\ UNCHANGED <<ledger, models>>

PublishModel ==
    /\ Len(models) < 3
    /\ IF Len(models) = 0 THEN TRUE ELSE models[Len(models)] # draft
    /\ draft = "absent" \/ ledger = "absent" \/ ledger = draft
    /\ models' = Append(models, draft)
    /\ ledger' = IF draft = "absent" /\ KeepHistory THEN ledger ELSE draft
    /\ UNCHANGED draft

\* 两次编辑可恢复最新内容。编辑、发布均递增 revision，旧检查可晚于新请求完成。
EditScript ==
    /\ scriptRev < 4
    /\ scriptRev' = scriptRev + 1
    /\ changed' \in IF Len(scripts) = 0 THEN {TRUE} ELSE BOOLEAN
    /\ UNCHANGED <<checks, scripts>>

CheckScript ==
    /\ changed
    /\ checks' = checks \cup {scriptRev}
    /\ UNCHANGED <<scriptRev, changed, scripts>>

FinishCheck(r) ==
    /\ checks' = checks \ {r}
    /\ IF (CheckRevision /\ r # scriptRev) \/ ~changed \/ scriptRev = 4
         THEN UNCHANGED <<scriptRev, changed, scripts>>
         ELSE /\ scripts' = Append(scripts, <<r, scriptRev>>)
              /\ scriptRev' = scriptRev + 1
              /\ changed' = FALSE

LifeCycle ==
    /\ IF product = "dev"
         THEN \/ product' = "deleted"
              \/ /\ Len(models) > 0 /\ (~RequireScript \/ Len(scripts) > 0)
                 /\ product' = "live"
         ELSE product' = "dev"
    /\ UNCHANGED <<draft, ledger, models, scriptRev, changed, checks, scripts>>

\* 未提交的外部检查可随时丢失。配额不足回滚整个事务，以停顿表示。
Crash ==
    /\ checks' = {}
    /\ UNCHANGED <<product, draft, ledger, models, scriptRev, changed, scripts>>

Next ==
    \/ Crash
    \/ /\ product # "deleted"
       /\ \/ LifeCycle
          \/ /\ EditModel \/ PublishModel
             /\ UNCHANGED <<product, scriptRev, changed, checks, scripts>>
          \/ /\ EditScript \/ CheckScript \/ (\E r \in checks : FinishCheck(r))
             /\ UNCHANGED <<product, draft, ledger, models>>
Spec == Init /\ [][Next]_vars

CompatibleHistory ==
    \A i, j \in DOMAIN models :
        models[i] = "absent" \/ models[j] = "absent" \/ models[i] = models[j]
CheckedDraft == \A n \in DOMAIN scripts : scripts[n][1] = scripts[n][2]
ReleaseReady == product = "live" => (Len(models) > 0 /\ Len(scripts) > 0)
=============================================================================
