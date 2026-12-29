--------------------------- MODULE ConfigPublish --------------------------
\* p4-device-ops §5.4、§6.2、§12.2，services/device/internal/biz 的产品配置（计划）。
\* 两个版本，发布或回退不能让现有生效版本出现空档，上传后清理不能复活草稿。
\* 省略产品整体删除和签名地址，维护对象是否已写入、上传结果是否已返回。
EXTENDS FiniteSets, Naturals
CONSTANTS AtomicSwitch, RecheckUpload
VARIABLES state, returned, published, removed
vars == <<state, returned, published, removed>>
Ids == {1, 2}
Active == {i \in Ids : state[i] = "active"}

Init ==
    /\ state = [i \in Ids |-> "uploading"] /\ returned = {}
    /\ published = FALSE /\ removed = {}

Put(i) ==
    /\ state[i] = "uploading" /\ returned' = returned \cup {i}
    /\ UNCHANGED <<state, published, removed>>

Draft(i) ==
    /\ i \in returned /\ (~RecheckUpload \/ state[i] = "uploading")
    /\ state' = [state EXCEPT ![i] = "draft"] /\ returned' = returned \ {i}
    /\ UNCHANGED <<published, removed>>

Remove(i) ==
    /\ state[i] \in {"uploading", "draft", "retired"}
    /\ state' = [state EXCEPT ![i] = "deleting"] /\ removed' = removed \cup {i}
    /\ UNCHANGED <<published, returned>>

Publish(i) ==
    /\ state[i] \in {"draft", "retired"}
    /\ state' = [j \in Ids |-> IF j \in Active THEN "retired"
                  ELSE IF j = i /\ (AtomicSwitch \/ Active = {}) THEN "active"
                  ELSE state[j]]
    /\ published' = TRUE
    /\ UNCHANGED <<returned, removed>>

Next == \E i \in Ids : Put(i) \/ Draft(i) \/ Remove(i) \/ Publish(i)
Spec == Init /\ [][Next]_vars
AlwaysOneActive == published => Cardinality(Active) = 1
NoResurrection == \A i \in removed : state[i] = "deleting"
=============================================================================
