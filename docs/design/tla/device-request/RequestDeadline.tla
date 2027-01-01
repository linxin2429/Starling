------------------------- MODULE RequestDeadline -------------------------
\* p4-device-ops §4.3；services/device/internal/service/consumer_request.go。
\* 一条请求，两次投递；时间按相对期限抽象。省略业务事务内部与网络传输。
EXTENDS Naturals
CONSTANTS CheckExecution, CheckReply, CheckDelivery
VARIABLES special, expired, attempt, phase, lateExecution, lateReply, doubleCharge
vars == <<special, expired, attempt, phase, lateExecution, lateReply, doubleCharge>>
Init == /\ special \in BOOLEAN /\ expired = FALSE /\ attempt = 1
        /\ phase = "ready"
        /\ lateExecution = FALSE /\ lateReply = FALSE /\ doubleCharge = FALSE

Expire == /\ ~expired /\ expired' = TRUE
          /\ UNCHANGED <<special, phase, attempt, lateExecution, lateReply, doubleCharge>>

Admit == /\ phase = "ready"
         /\ LET run == ~(expired /\ special /\ CheckExecution)
                debit == ~expired /\ (~CheckDelivery \/ attempt = 1)
            IN /\ phase' = IF run THEN "processing" ELSE "done"
               /\ lateExecution' = (lateExecution \/ (run /\ special /\ expired))
               /\ doubleCharge' = (doubleCharge \/ (attempt = 2 /\ debit))
         /\ UNCHANGED <<special, expired, attempt, lateReply>>

Complete == /\ phase = "processing"
            /\ lateReply' = (lateReply \/ (expired /\ ~CheckReply))
            /\ phase' = "done"
            /\ UNCHANGED <<special, expired, attempt, lateExecution, doubleCharge>>

Retry == /\ phase # "ready" /\ attempt = 1
         /\ phase' = "ready" /\ attempt' = 2
         /\ UNCHANGED <<special, expired, lateExecution, lateReply, doubleCharge>>

Next == Expire \/ Admit \/ Complete \/ Retry
Spec == Init /\ [][Next]_vars
SkipStale == ~lateExecution
ReplyInTime == ~lateReply
FirstOnly == ~doubleCharge
=============================================================================
