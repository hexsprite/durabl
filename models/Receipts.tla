---- MODULE Receipts ----
EXTENDS Naturals
Ops == {"complete", "release"}
Requests == (1..2) \X Ops
VARIABLES owner, status, applied, receipts, answers
vars == <<owner, status, applied, receipts, answers>>
Init == /\ owner = 1 /\ status = "active"
        /\ applied = {} /\ receipts = {} /\ answers = {}
\* Store the effect and token/operation receipt in the same Mongo update.
\* Ack loss leaves the requester free to retry after another worker claims.
Write(r) == /\ status = "active" /\ r[1] = owner
            /\ status' = IF r[2] = "release" THEN "pending" ELSE "completed"
            /\ receipts' = receipts \cup {r} /\ applied' = applied \cup {r}
            /\ answers' \in {answers, answers \cup {r}}
            /\ UNCHANGED owner
Reclaim == /\ status = "pending" /\ owner = 1
           /\ owner' = 2 /\ status' = "active"
           /\ UNCHANGED <<applied, receipts, answers>>
RetryMiss(r) == /\ ~(status = "active" /\ owner = r[1])
                /\ r \in receipts /\ answers' = answers \cup {r}
                /\ UNCHANGED <<owner, status, receipts, applied>>
Next == Reclaim \/ \E r \in Requests : Write(r) \/ RetryMiss(r)
Spec == Init /\ [][Next]_vars
AnswersJustified == answers \subseteq applied
Recoverable == applied \subseteq receipts
OneOutcome == \A t \in 1..2 : ~(<<t,"release">> \in applied /\ <<t,"complete">> \in applied)
====
