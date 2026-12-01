---- MODULE Lease ----
EXTENDS Naturals
CONSTANT Recheck
VARIABLES observedAttempt, status, token, now, stamp, cutoff, finisher, revokedFresh
vars == <<observedAttempt, status, token, now, stamp, cutoff, finisher, revokedFresh>>

Init == /\ observedAttempt = 0 /\ status = "pending" /\ token = 0 /\ now = 0 /\ stamp = 0
        /\ cutoff = 0 /\ finisher = 0 /\ revokedFresh = FALSE
Tick == /\ now < 4 /\ now' = now + 1
        /\ UNCHANGED <<observedAttempt, status, token, stamp, cutoff, finisher, revokedFresh>>
Claim == /\ status = "pending" /\ token < 2
         /\ status' = "active" /\ token' = token + 1 /\ stamp' = now
         /\ UNCHANGED <<observedAttempt, now, cutoff, finisher, revokedFresh>>
Heartbeat(t) == /\ status = "active" /\ t = token /\ stamp' = now
                /\ UNCHANGED <<observedAttempt, status, token, now, cutoff, finisher, revokedFresh>>
\* Visibility is one tick. Keep the original sweep cutoff across the await.
ReadExpired == /\ cutoff = 0 /\ status = "active" /\ stamp + 1 < now
               /\ cutoff' = now - 1 /\ observedAttempt' = token
               /\ UNCHANGED <<status, token, now, stamp, finisher, revokedFresh>>
Recover == /\ cutoff > 0 /\ cutoff' = 0
           /\ LET applies == status = "active" /\ (~Recheck \/ stamp < cutoff)
              IN /\ status' = IF applies THEN
                                 IF observedAttempt = 2 THEN "failed" ELSE "pending"
                              ELSE status
                 /\ revokedFresh' = (revokedFresh \/ (applies /\ stamp >= cutoff))
           /\ UNCHANGED <<observedAttempt, token, now, stamp, finisher>>
\* Both workers retain their original token after expiry or reclaim.
Finish(t) == /\ t <= token /\ t = token /\ status \in {"active", "failed"}
             /\ status' = "completed" /\ finisher' = t
             /\ UNCHANGED <<observedAttempt, token, now, stamp, cutoff, revokedFresh>>
\* A normal retryable failure can return attempt one to pending mid-sweep.
FailAndRetry == /\ token = 1 /\ status = "active" /\ status' = "pending"
                /\ UNCHANGED <<observedAttempt, token, now, stamp, cutoff, finisher, revokedFresh>>
Next == FailAndRetry \/ Tick \/ Claim \/ ReadExpired \/ Recover
        \/ \E t \in 1..2 : Heartbeat(t) \/ Finish(t)
Spec == Init /\ [][Next]_vars
RenewedLeaseSurvives == ~revokedFresh
OnlyCurrentClaimFinishes == status = "completed" => finisher = token
NoLateCompletion == [][~(status = "failed" /\ status' = "completed")]_vars
====
