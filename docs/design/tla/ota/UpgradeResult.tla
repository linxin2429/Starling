---------------------------- MODULE UpgradeResult ----------------------------
\* ota.md §5.5～5.7、§6.2～6.5、§7.2 与 p4-jobs.md §5.6。
\* 对应 services/ota（模块行、回报、释放）与 services/command（Jobs），均为设计阶段。
\* 进度不能证明升级成功。迟到确认不能清除新尝试或吞掉更新的判定。持续可清理时结束后清空占用。
\* 一台设备一个模块，两次尝试。固定版本序列为原版本、回滚、目标，省略差分包和下载。
EXTENDS Naturals
CONSTANTS NeedVersion, CheckReport, Release
VARIABLES attempt, phase, epoch, preparedEpoch, flashed, due, replies, lost, ended, maintenanceReady
moduleVars == <<attempt, phase, epoch, preparedEpoch, flashed, due, replies, lost, ended>>
vars == <<moduleVars, maintenanceReady>>
Open == {"prepared", "upgrading"}
Final == {"success", "failed"}
\* 一次尝试最多一次进度和一次终态，按发送时的尝试与内容版本匹配。
Version == IF phase \in Final THEN 2 ELSE 1
Key == <<attempt, Version>>
Init ==
    /\ maintenanceReady = TRUE
    /\ attempt = 0 /\ phase = "idle" /\ epoch = 1 /\ preparedEpoch = 1
    /\ flashed = FALSE /\ due = FALSE /\ replies = {}
    /\ lost = FALSE /\ ended = FALSE

\* 第一次占用，或者超时后在上一次占用已过期时接管。重做同一次准备不改变判定。
Prepare ==
    /\ ~ended /\ epoch # 3 /\ attempt < 2
    /\ attempt' = attempt + 1 /\ phase' = "prepared" /\ preparedEpoch' = epoch
    /\ flashed' = FALSE /\ due' = FALSE
    /\ UNCHANGED <<epoch, replies, lost, ended>>
\* 进度 100 来自重启前的会话。先收到重启后的旧版本，仍需判失败。
Flash ==
    /\ phase \in Open /\ ~flashed
    /\ flashed' = TRUE /\ due' = TRUE
    /\ phase' = IF ~NeedVersion THEN "success"
                ELSE IF epoch > preparedEpoch THEN "failed" ELSE "upgrading"
    /\ UNCHANGED <<attempt, epoch, preparedEpoch, replies, lost, ended>>
Inform(e) ==
    /\ e > epoch /\ epoch' = e
    /\ phase' = IF phase \notin Open THEN phase
                ELSE IF e = 3 THEN "success"
                ELSE IF flashed THEN "failed" ELSE phase
    /\ due' = (due \/ phase' # phase)
    /\ UNCHANGED <<attempt, preparedEpoch, flashed, replies, lost, ended>>

\* 回报到达后允许应答迟到、重复、丢失，提交前失败则等价于保持原状态重试。
Report ==
    /\ due /\ replies' = replies \cup {Key}
    /\ UNCHANGED <<attempt, phase, epoch, preparedEpoch, flashed, due, lost, ended>>
Reply(k) ==
    /\ k \in replies /\ phase # "idle" /\ (~CheckReport \/ k = Key)
    /\ phase' = IF k[2] = 2 THEN "idle" ELSE phase
    /\ due' = FALSE
    /\ lost' = (lost \/ (k # Key /\ (due \/ k[2] = 2)))
    /\ UNCHANGED <<attempt, epoch, preparedEpoch, flashed, replies, ended>>
End ==
    /\ ~ended /\ ended' = TRUE
    /\ UNCHANGED <<attempt, phase, epoch, preparedEpoch, flashed, due, replies, lost>>
Clean ==
    /\ maintenanceReady /\ Release /\ ended /\ phase # "idle"
    /\ phase' = "idle" /\ due' = FALSE
    /\ UNCHANGED <<attempt, epoch, preparedEpoch, flashed, replies, lost, ended>>
ModuleStep ==
    \/ Prepare \/ Flash \/ Report \/ End \/ Clean
    \/ \E e \in {2, 3} : Inform(e)
    \/ \E k \in replies : Reply(k)
\* maintenance.ota 可以反复或永久失去扫描、提交能力。故障保留占用和待释放标记。
Next ==
    \/ ModuleStep /\ UNCHANGED maintenanceReady
    \/ maintenanceReady' = ~maintenanceReady /\ UNCHANGED moduleVars
Spec == Init /\ [][Next]_vars /\ WF_moduleVars(Clean)
VersionEvidence == phase = "success" => epoch = 3
NoLostResult == ~lost
EventuallyFree == (<>[]maintenanceReady) => (ended ~> (phase = "idle"))
=============================================================================
