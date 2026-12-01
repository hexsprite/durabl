---- MODULE Lifecycle ----
EXTENDS Naturals
\* Single tracked job, at most three claim generations, two attempts per run.
\* follower means a pending same-key job is occupying the pending index slot.
VARIABLES status, attempt, generation, holder, follower, actor
vars == <<status, attempt, generation, holder, follower, actor>>
Init == /\ status = "pending" /\ attempt = 0 /\ generation = 0
        /\ holder = 0 /\ follower = FALSE /\ actor = 0
Claim == /\ status = "pending" /\ attempt < 2 /\ generation < 3
         /\ status' = "active" /\ generation' = generation + 1
         /\ holder' = generation + 1 /\ attempt' = attempt + 1
         /\ UNCHANGED <<actor, follower>>
EnqueueFollower == /\ status = "active" /\ ~follower /\ follower' = TRUE
                   /\ UNCHANGED <<status, attempt, generation, holder, actor>>
Settle(t,op) ==
    /\ status = "active" /\ t = holder
    /\ status' = IF op = "complete" THEN "completed"
                 ELSE IF op = "fatal" THEN "failed"
                 ELSE IF follower THEN "superseded"
                 ELSE IF op = "release" \/ attempt < 2 THEN "pending"
                 ELSE "failed"
    /\ attempt' = IF op = "release" /\ ~follower THEN attempt - 1 ELSE attempt
    /\ holder' = IF op = "release" /\ ~follower THEN 0 ELSE holder
    /\ actor' = t /\ UNCHANGED <<generation, follower>>
\* retry() requires failed and a free pending slot. A successful manual replay
\* clears the token and restores the budget; later claim mints a fresh token.
Replay == /\ status = "failed" /\ ~follower /\ status' = "pending"
          /\ attempt' = 0 /\ holder' = 0 /\ actor' = 0
          /\ UNCHANGED <<generation, follower>>
Next == Claim \/ EnqueueFollower \/ Replay
        \/ \E t \in 1..3, op \in {"complete","release","fail","fatal"} : Settle(t,op)
Spec == Init /\ [][Next]_vars
Budget == attempt \in 0..2 /\ (status = "active" => attempt > 0)
CurrentWriter == status \in {"failed","superseded","completed"} => actor = generation
Covered == status = "superseded" => follower
====
