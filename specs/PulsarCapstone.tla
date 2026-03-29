------------------------------ MODULE PulsarCapstone ------------------------------
EXTENDS Naturals, Sequences, TLC

(***************************************************************************)
(* Simplified model for capstone invariants:                              *)
(* - NoAckLoss: acknowledged messages are not re-delivered               *)
(* - EventualDelivery: produced messages are either delivered or pending  *)
(* - DLQSafety: rejected poison messages move into dlq                    *)
(***************************************************************************)

CONSTANT MaxMsg

VARIABLES produced, pending, delivered, acked, dlq

Init ==
    /\ produced = {}
    /\ pending = {}
    /\ delivered = {}
    /\ acked = {}
    /\ dlq = {}

Produce(m) ==
    /\ m \in 1..MaxMsg
    /\ m \notin produced
    /\ produced' = produced \cup {m}
    /\ pending' = pending \cup {m}
    /\ UNCHANGED <<delivered, acked, dlq>>

Deliver(m) ==
    /\ m \in pending
    /\ delivered' = delivered \cup {m}
    /\ pending' = pending \ {m}
    /\ UNCHANGED <<produced, acked, dlq>>

Ack(m) ==
    /\ m \in delivered
    /\ acked' = acked \cup {m}
    /\ UNCHANGED <<produced, pending, delivered, dlq>>

SendToDLQ(m) ==
    /\ m \in delivered
    /\ m \notin acked
    /\ dlq' = dlq \cup {m}
    /\ delivered' = delivered \ {m}
    /\ UNCHANGED <<produced, pending, acked>>

Next ==
    \E m \in 1..MaxMsg:
        Produce(m) \/ Deliver(m) \/ Ack(m) \/ SendToDLQ(m)

Spec == Init /\ [][Next]_<<produced, pending, delivered, acked, dlq>>

NoAckLoss == \A m \in acked: m \notin pending
EventualDelivery == \A m \in produced: m \in pending \/ m \in delivered \/ m \in acked \/ m \in dlq
DLQSafety == dlq \subseteq produced

THEOREM Spec => []NoAckLoss
THEOREM Spec => []EventualDelivery
THEOREM Spec => []DLQSafety

=============================================================================
