---------------------------- MODULE RegistrationCheck ----------------------------
\* p4-credentials §5.4，services/device/internal/biz/registration.go。
\* 窗口内同一签名最多一个请求进入 product，未确认占用时不能发起验签。
\* 两个已通过限流和时间校验的请求共享一个 nonce，允许 SET NX 生效后丢应答。
\* 省略限流、产品响应、窗口到期、时钟漂移与存储数据丢失。
EXTENDS Naturals
CONSTANT FailClosed
VARIABLES phase, held
vars == <<phase, held>>
Requests == {1, 2}

Init == /\ phase = [i \in Requests |-> "start"]
        /\ held = FALSE

Claim(i) ==
    /\ phase[i] = "start"
    /\ \/ /\ held' = held
          /\ \E reply \in {"denied", "unknown"}: phase' = [phase EXCEPT ![i] = reply]
       \/ /\ ~held
          /\ held' = TRUE
          /\ \E reply \in {"claimed", "unknown"}: phase' = [phase EXCEPT ![i] = reply]

Verify(i) ==
    /\ phase[i] \in {"claimed", "unknown"}
    /\ UNCHANGED held
    /\ phase' = [phase EXCEPT ![i] = IF phase[i] = "claimed" \/ ~FailClosed THEN "verify" ELSE "denied"]

Next == \E i \in Requests: Claim(i) \/ Verify(i)
Spec == Init /\ [][Next]_vars
SingleVerifier == ~(phase[1] = "verify" /\ phase[2] = "verify")
ConfirmedOnly == [][\A i \in Requests: (phase'[i] = "verify" /\ phase[i] # "verify") => phase[i] = "claimed"]_vars
================================================================================
