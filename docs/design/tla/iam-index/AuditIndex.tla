--------------------------- MODULE AuditIndex ---------------------------
\* IAM 设计第 7 节，services/iam/internal/data/migrations。
\* 父索引已存在。忽略分区内容与业务写入，按单条语句的持久结果建模。
EXTENDS Naturals
CONSTANTS RequireAttach, RepairInvalid
VARIABLES indexes, building, done
vars == <<indexes, building, done>>

TypeOK ==
    /\ indexes \in [1..3 -> {"none", "invalid", "ready", "attached", "future"}]
    /\ building \in 0..2
    /\ done \in BOOLEAN

Init ==
    /\ indexes = <<"none", "none", "future">>
    /\ building = 0
    /\ done = FALSE

NewPartition ==
    /\ indexes[3] = "future"
    /\ indexes' = [indexes EXCEPT ![3] = "attached"]
    /\ UNCHANGED <<building, done>>

\* 任何一步都可能退出。非事务语句已经完成的部分保留，重启后再查目录。
Crash ==
    /\ ~done
    /\ building' = 0
    /\ UNCHANGED <<indexes, done>>

Change(i, state, next) ==
    /\ indexes' = [indexes EXCEPT ![i] = state]
    /\ building' = next
    /\ UNCHANGED done

Completed(i) ==
    \/ indexes[i] = "attached"
    \/ ~RequireAttach /\ indexes[i] = "ready"

Work ==
    /\ ~done
    /\ \/ /\ building # 0
          /\ Change(building, "ready", 0)
       \/ /\ building = 0
          /\ \E i \in 1..2 :
               /\ ~Completed(i)
               /\ \/ /\ indexes[i] = "none"
                     /\ Change(i, "invalid", i)
                  \/ /\ indexes[i] = "invalid"
                     /\ RepairInvalid
                     /\ Change(i, "none", 0)
                  \/ /\ indexes[i] = "ready"
                     /\ Change(i, "attached", 0)
       \/ /\ \A i \in 1..2 : Completed(i)
          /\ done' = TRUE
          /\ UNCHANGED <<indexes, building>>

Spec == Init /\ [][Work \/ Crash \/ NewPartition]_vars /\ WF_vars(Work)
AllAttached == done => \A i \in 1..3 : indexes[i] \in {"attached", "future"}
EventuallyDone == (<>[][~Crash]_vars) => <>done
=============================================================================
