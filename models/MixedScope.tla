---- MODULE MixedScope ----
EXTENDS Naturals
\* One key and three producers. Producer 1 uses the default scope, 2 and 3
\* use pending scope. Write abstracts one Mongo admission and its result.
\* Begin may observe an existing conflict or proceed to a competing insert.
\* The .trace.mjs adapter records two active claims racing on a replica set.
CONSTANT SharedSlots
VARIABLES phase, status, jobs, conflicts
vars == <<phase, status, jobs, conflicts>>
P == 1..3
Scope(p) == IF p = 1 THEN "default" ELSE "pending"
Init == /\ phase = [p \in P |-> "idle"] /\ status = [p \in P |-> "pending"]
        /\ jobs = {} /\ conflicts = {}
Opposite(p) == {j \in jobs : Scope(j) # Scope(p)}
Begin(p,s) == /\ phase[p] = "idle" /\ status' = [status EXCEPT ![p] = s]
              /\ phase' = [phase EXCEPT ![p] = IF SharedSlots \/ Opposite(p) = {} THEN "ready" ELSE "done"]
              /\ conflicts' = IF SharedSlots \/ Opposite(p) = {} THEN conflicts ELSE conflicts \cup {p}
              /\ UNCHANGED jobs
Collides(p,j) == (SharedSlots \/ Scope(p) = Scope(j)) /\
                 (Scope(p) = "default" \/ Scope(j) = "default" \/ status[p] = status[j])
Write(p) == /\ phase[p] = "ready" /\ phase' = [phase EXCEPT ![p] = "done"]
            /\ LET blocked == \E j \in jobs : Collides(p,j)
               IN /\ jobs' = IF blocked THEN jobs ELSE jobs \cup {p}
                  /\ conflicts' = IF blocked /\ Opposite(p) # {} THEN conflicts \cup {p} ELSE conflicts
            /\ UNCHANGED status
Finish(p) == /\ p \in jobs /\ jobs' = jobs \ {p} /\ UNCHANGED <<phase, status, conflicts>>
Next == \E p \in P : Write(p) \/ Finish(p) \/ \E s \in {"pending","active"} : Begin(p,s)
Spec == Init /\ [][Next]_vars
OneLiveScope == \A p,j \in jobs : Scope(p) = Scope(j)
SlotCapacity == \A p,j \in jobs : p # j => (Scope(p) = "pending" /\ status[p] # status[j])
====
