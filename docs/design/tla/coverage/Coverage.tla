---------------------------- MODULE Coverage ----------------------------
\* docs/design/ci-cache.md 集成覆盖率的交接，scripts/integration.py
\* 和 tools/cmd/diffcover。一个写者、一个汇总者，保留一次替换和两次编辑。
\* 其余模块始终可读。省略摘要碰撞、主动伪造、文件系统内部步骤和永久阻塞。
EXTENDS Naturals
CONSTANT Fault
VARIABLES phase, edit, stamp, checked, file, accepted
vars == <<phase, edit, stamp, checked, file, accepted>>

NoStamp == 3
Init == /\ phase = "testing" /\ edit = 0 /\ stamp = NoStamp
        /\ checked = NoStamp /\ file = "absent" /\ accepted = FALSE

\* 在开始与结束之间改回原文，内容相同但版本不同。
Content(v) == IF v = 1 THEN "new" ELSE "original"
Edit == /\ phase # "done" /\ edit < 2 /\ edit' = edit + 1
        /\ UNCHANGED <<phase, stamp, checked, file, accepted>>

Publish ==
    /\ phase = "testing" /\ phase' = "inspect"
    /\ \/ /\ (edit = 0 \/ Fault = "late")
          /\ stamp' = edit /\ file' = "original"
       \/ /\ stamp' = NoStamp /\ file' = "absent"
    /\ UNCHANGED <<edit, checked, accepted>>

Replace ==
    /\ phase \in {"inspect", "merge"} /\ file = "original"
    /\ file' \in {"absent", "other"}
    /\ UNCHANGED <<phase, edit, stamp, checked, accepted>>

Inspect ==
    /\ phase = "inspect"
    /\ checked' = edit
    /\ phase' = IF stamp # NoStamp /\ file # "absent" THEN "merge" ELSE "done"
    /\ UNCHANGED <<edit, stamp, file, accepted>>

Merge ==
    /\ phase = "merge" /\ phase' = "done"
    /\ (Fault # "stall" \/ file # "absent")
    /\ accepted' = ((Fault = "stale" \/ Content(checked) = Content(stamp))
                     /\ Content(edit) = Content(checked)
                     /\ (Fault = "version" \/ edit = checked)
                     /\ (file = "original" \/ (Fault = "reopen" /\ file = "other")))
    /\ UNCHANGED <<edit, stamp, checked, file>>

Advance == Publish \/ Inspect \/ Merge
Next == Advance \/ Edit \/ Replace
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance)
Sound == accepted => (stamp = 0 /\ checked = edit /\ Content(edit) = "original" /\ file = "original")
Finished == <>(phase = "done")
=============================================================================
