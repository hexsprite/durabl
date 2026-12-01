---- MODULE Admission ----
EXTENDS Naturals, FiniteSets
Clients == {1,2}
VARIABLES pc, used, closed, lateStart
vars == <<pc, used, closed, lateStart>>
Init == /\ pc = [c \in Clients |-> "idle"] /\ used = 0 /\ closed = FALSE /\ lateStart = FALSE
\* Poll/push reserve before claimNext awaits. Inline arrivals may wait.
Reserve(c) == /\ ~closed /\ pc[c] = "idle" /\ used = 0
              /\ used' = used + 1 /\ pc' = [pc EXCEPT ![c] = "reserved"]
              /\ UNCHANGED <<closed, lateStart>>
QueueWaiter(c) == /\ ~closed /\ pc[c] = "idle" /\ used = 1
                  /\ pc' = [pc EXCEPT ![c] = "waiting"] /\ UNCHANGED <<used, closed, lateStart>>
Admit(c) == /\ pc[c] = "reserved" /\ ~closed /\ pc' = [pc EXCEPT ![c] = "running"]
            /\ lateStart' = (lateStart \/ closed) /\ UNCHANGED <<used, closed>>
Release(c) == /\ pc[c] \in {"reserved","running"}
              /\ LET waiting == {w \in Clients : pc[w] = "waiting"}
                 IN IF waiting # {} /\ ~closed
                    THEN /\ pc' = [pc EXCEPT ![c] = "idle", ![CHOOSE w \in waiting : TRUE] = "reserved"]
                         /\ UNCHANGED used
                    ELSE /\ pc' = [pc EXCEPT ![c] = "idle"] /\ used' = used - 1
              /\ UNCHANGED <<closed, lateStart>>
Shutdown == /\ ~closed /\ closed' = TRUE
            /\ pc' = [c \in Clients |-> IF pc[c] = "waiting" THEN "idle" ELSE pc[c]]
            /\ UNCHANGED <<used, lateStart>>
Next == Shutdown \/ \E c \in Clients : Reserve(c) \/ QueueWaiter(c) \/ Admit(c) \/ Release(c)
Spec == Init /\ [][Next]_vars
SlotsBalanced == used = Cardinality({c \in Clients : pc[c] \in {"reserved","running"}}) /\ used <= 1
AdmissionClosed == ~lateStart /\ (closed => \A c \in Clients : pc[c] # "waiting")
====
