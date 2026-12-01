---- MODULE Coalescing ----
EXTENDS Naturals
\* One type/key, pending scope, two distinct submissions and an initial holder.
P == {1,2}
VARIABLES active, pending, pc, retired, replaced, frozen
vars == <<active, pending, pc, retired, replaced, frozen>>
Init == /\ active = 3 /\ frozen = 3 /\ pending = 0
        /\ pc = [p \in P |-> "replace"] /\ retired = {} /\ replaced = {}
Replace(p) == /\ pc[p] = "replace"
              /\ pc' = [pc EXCEPT ![p] = IF pending = 0 THEN "insert" ELSE "ok"]
              /\ pending' = IF pending = 0 THEN 0 ELSE p
              /\ replaced' = IF pending = 0 THEN replaced ELSE replaced \cup {pending}
              /\ UNCHANGED <<active, frozen, retired>>
Insert(p) == /\ pc[p] = "insert"
             /\ pc' = [pc EXCEPT ![p] = IF active = 0 THEN "ok" ELSE "upsert"]
             /\ active' = IF active = 0 THEN p ELSE active
             /\ frozen' = IF active = 0 THEN p ELSE frozen
             /\ UNCHANGED <<pending, retired, replaced>>
Upsert(p) == /\ pc[p] = "upsert" /\ pending' = p /\ pc' = [pc EXCEPT ![p] = "ok"]
             /\ replaced' = IF pending = 0 THEN replaced ELSE replaced \cup {pending}
             /\ UNCHANGED <<active, frozen, retired>>
\* Successful completion or supersession frees the active index slot.
Retire == /\ active # 0 /\ retired' = retired \cup {active}
          /\ active' = 0 /\ frozen' = 0 /\ UNCHANGED <<pc, pending, replaced>>
Claim == /\ active = 0 /\ pending # 0 /\ active' = pending /\ frozen' = pending
         /\ pending' = 0 /\ UNCHANGED <<pc, retired, replaced>>
Next == Claim \/ Retire \/ \E p \in P : Replace(p) \/ Insert(p) \/ Upsert(p)
Spec == Init /\ [][Next]_vars
ActivePayloadStable == active = frozen
SuccessAccountedFor == \A p \in P : pc[p] = "ok" => p \in ({active,pending} \cup retired \cup replaced)
====
