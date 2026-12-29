-------------------------- MODULE CertificateBinding --------------------------
\* pki.md §5、§6，ADR-0039。services/pki/internal/data/{ca,store,crl}.go。
\* 两代签发者，一次签发及其重试，同名设备可替换。省略证书材料、时钟偏差及连接端缓存。
\* 目标：签发按提交时的当前代落库；权威查询不能让失效或同名异标识的绑定通过；
\* 同代重导入不得回退 CRL 计数，历史代次仍可出具列表。
EXTENDS Naturals

CONSTANTS LockIssuer, MatchIdentity, PreserveNumber
Issuers == {1, 2}
VARIABLES current, device, request, cert, expired, revoked, events,
          accepted, number, highest
vars == <<current, device, request, cert, expired, revoked, events,
          accepted, number, highest>>
Empty == [issuer |-> 0, id |-> 0]
Init ==
    /\ current = 1 /\ device = 1 /\ request = Empty
    /\ cert = [binding |-> Empty, atCommit |-> 0]
    /\ expired = FALSE /\ revoked = FALSE /\ events = 0
    /\ accepted = {}
    /\ number = [i \in Issuers |-> 0]
    /\ highest = number

Import(i) ==
    /\ i >= current
    /\ current' = i
    /\ number' = IF PreserveNumber THEN number ELSE [number EXCEPT ![i] = 0]
    /\ UNCHANGED <<device, request, cert, expired, revoked, events, accepted, highest>>

\* 先核对设备与构造候选，再在同一个共享锁事务内复核当前签发者并写入。
Prepare ==
    /\ request = Empty /\ cert.binding = Empty
    /\ request' = [issuer |-> current, id |-> device]
    /\ UNCHANGED <<current, device, cert, expired, revoked, events, accepted, number, highest>>

Commit ==
    /\ request # Empty
    /\ request' = Empty
    /\ IF LockIssuer /\ request.issuer # current
         THEN UNCHANGED cert
         ELSE cert' = [binding |-> request, atCommit |-> current]
    /\ UNCHANGED <<current, device, expired, revoked, events, accepted, number, highest>>

Interrupt ==
    /\ request' = Empty
    /\ UNCHANGED <<current, device, cert, expired, revoked, events, accepted, number, highest>>

Replace ==
    /\ device = 1 /\ device' = 2
    /\ UNCHANGED <<current, request, cert, expired, revoked, events, accepted, number, highest>>

Expire ==
    /\ cert.binding # Empty /\ expired' = TRUE
    /\ UNCHANGED <<current, device, request, cert, revoked, events, accepted, number, highest>>

Revoke ==
    /\ cert.binding # Empty
    /\ revoked' = TRUE
    /\ events' = IF revoked THEN events ELSE events + 1
    /\ UNCHANGED <<current, device, request, cert, expired, accepted, number, highest>>

\* 观察主库快照与本次设备上下文的匹配结果，已建立连接的复核另计。
Resolve ==
    /\ cert.binding # Empty /\ ~expired /\ ~revoked
    /\ ~MatchIdentity \/ cert.binding.id = device
    /\ accepted' = accepted \cup {<<device, expired, revoked>>}
    /\ UNCHANGED <<current, device, request, cert, expired, revoked, events, number, highest>>

List(i) ==
    /\ i <= current /\ number[i] < 2
    /\ number' = [number EXCEPT ![i] = @ + 1]
    /\ highest' = [highest EXCEPT ![i] = IF @ < number'[i] THEN number'[i] ELSE @]
    /\ UNCHANGED <<current, device, request, cert, expired, revoked, events, accepted>>

Next ==
    \/ Prepare \/ Commit \/ Interrupt \/ Replace \/ Expire \/ Revoke \/ Resolve
    \/ \E i \in Issuers : Import(i) \/ List(i)
Spec == Init /\ [][Next]_vars
CurrentAtCommit == cert.binding.issuer = cert.atCommit
BindingValid ==
    /\ events = (IF revoked THEN 1 ELSE 0)
    /\ accepted \subseteq {<<cert.binding.id, FALSE, FALSE>>}
MonotoneList == number = highest
=============================================================================
