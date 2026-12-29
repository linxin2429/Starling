----------------------------- MODULE DownlinkWindow -----------------------------
\* command §5.5、connector §6.11、device-sdk §6.4、data-plane §12.2。
\* services/command/internal/biz/dispatch.go，services/connector/internal/biz/downlink/delivery.go，
\* third_party/mochi-mqtt/clients.go，sdk/device-go/dedup/store.go。
\* 超时重发在平台截止前准入。设备收到时去重记录尚在才能压住重复执行。
\* 截取首次执行后回执和应答均丢失的情形。固定 MQTT 3.1.1、有效期超过十分钟、一次补发。
EXTENDS Naturals

CONSTANTS Delay, Evict, Fault
VARIABLES now, phase, cached, executions, admitted
vars == <<now, phase, cached, executions, admitted>>

\* 0 为接近平台截止但尚未截止，1 为平台已截止、设备窗口尚未到期，2 为设备记录已到期。
Init ==
    /\ now = 0 /\ phase = "unknown" /\ cached = TRUE
    /\ executions = 1 /\ admitted = "none"

Admit ==
    /\ phase = "unknown" /\ (now = 0 \/ Fault = "ignoreExpiry")
    /\ admitted' = IF now = 0 THEN "timely" ELSE "late"
    /\ phase' = "queued"
    /\ UNCHANGED <<now, cached, executions>>

Tick ==
    /\ now < 2 /\ (phase # "queued" \/ Delay)
    /\ now' = now + 1 /\ cached' = (cached /\ now' < 2)
    /\ UNCHANGED <<phase, executions, admitted>>

CapacityPressure ==
    /\ Evict /\ cached /\ phase # "received"
    /\ cached' = FALSE
    /\ UNCHANGED <<now, phase, executions, admitted>>

Receive ==
    /\ phase = "queued"
    /\ phase' = "received"
    /\ executions' = IF cached /\ Fault # "ignoreCache" THEN executions ELSE executions + 1
    /\ UNCHANGED <<now, cached, admitted>>

Next == Admit \/ Tick \/ CapacityPressure \/ Receive
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ phase \in {"unknown", "queued", "received"} /\ now \in 0..2
    /\ cached \in BOOLEAN /\ executions \in 1..2 /\ admitted \in {"none", "timely", "late"}
TimelyAdmission == admitted # "late"
PresentSuppresses == cached => executions = 1
OneExecution == executions = 1
==================================================================================
