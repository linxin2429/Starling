----------------------------- MODULE DeviceFile ---------------------------
\* p4-device-ops §5.5、§6.3、§7.3、§12.2，services/device/internal/biz
\* 的文件状态与 file-cleanup.device（计划 DO-11）。
\* 行锁内复核防止已放弃会话复活。到期删除在持续成功的清理轮次中释放容量。
\* 从成功预留并上传开始，只有一次 complete。省略重复 PUT、摘要错误和用户删除。
CONSTANTS CheckState, ReleaseBytes, Delay
VARIABLES file, phase, request, object, reserved, abandoned, tick
vars == <<file, phase, request, object, reserved, abandoned, tick>>

Init ==
    /\ file = "pending" /\ phase = "valid" /\ request = "none"
    /\ object = TRUE /\ reserved = TRUE /\ abandoned = FALSE /\ tick = FALSE

Arrive ==
    /\ phase = "valid" /\ file = "pending" /\ request = "none"
    /\ request' = "queued"
    /\ UNCHANGED <<file, phase, object, reserved, abandoned, tick>>

Head ==
    /\ request = "queued" /\ object
    /\ request' = "checked"
    /\ UNCHANGED <<file, phase, object, reserved, abandoned, tick>>

Complete ==
    /\ request = "checked" /\ file # "gone"
    /\ IF ~CheckState \/ file = "pending"
       THEN /\ file' = "ready" /\ request' = "success"
       ELSE /\ UNCHANGED file /\ request' = "rejected"
    /\ UNCHANGED <<phase, object, reserved, abandoned, tick>>

Abort ==
    /\ file = "pending" /\ file' = "deleting" /\ abandoned' = TRUE
    /\ UNCHANGED <<phase, request, object, reserved, tick>>

Expire ==
    /\ phase = "valid"
    /\ (Delay \/ request \notin {"queued", "checked"})
    /\ phase' = "expired"
    /\ UNCHANGED <<file, request, object, reserved, abandoned, tick>>

GraceOver ==
    /\ phase = "expired" /\ phase' = "due"
    /\ UNCHANGED <<file, request, object, reserved, abandoned, tick>>

\* 每一轮访问此行，最多推进一个持久化步骤。对象已删后可以退出并重做。
Sweep ==
    /\ tick' = ~tick
    /\ CASE file = "pending" /\ phase # "valid" ->
                /\ file' = "deleting" /\ UNCHANGED <<object, reserved>>
         [] file = "deleting" /\ phase = "due" /\ object ->
                /\ object' = FALSE /\ UNCHANGED <<file, reserved>>
         [] file = "deleting" /\ ~object ->
                /\ file' = "gone" /\ reserved' = ~ReleaseBytes /\ UNCHANGED object
         [] OTHER -> UNCHANGED <<file, object, reserved>>
    /\ UNCHANGED <<phase, request, abandoned>>

Next == Arrive \/ Head \/ Complete \/ Abort \/ Expire \/ GraceOver \/ Sweep
Spec == Init /\ [][Next]_vars
NeverRevive == file = "ready" => ~abandoned /\ object
TimelyComplete == ~abandoned => request # "rejected"
ReleaseEventually ==
    ([]<>tick /\ []<>(~tick)) => ((phase = "due" /\ file = "deleting") ~> ~reserved)
=============================================================================
