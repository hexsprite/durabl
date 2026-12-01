---- MODULE Replay ----
EXTENDS Naturals
\* One named step, two attempts. Distinct results identify which attempt ran.
VARIABLES attempt, pc, record, effects, answer, keys, replayed
vars == <<attempt, pc, record, effects, answer, keys, replayed>>
Init == /\ attempt = 1 /\ pc = "lookup" /\ record = 0 /\ effects = 0
        /\ keys = {} /\ answer = 0 /\ replayed = FALSE
Lookup == /\ pc = "lookup" /\ pc' = IF record = 0 THEN "invoke" ELSE "done"
          /\ answer' = record /\ UNCHANGED <<attempt, record, effects, keys, replayed>>
StepKey == <<"job-1", 0, "charge">>
Invoke == /\ pc = "invoke" /\ effects' = effects + 1 /\ pc' = "append"
          /\ keys' = keys \cup {StepKey}
          /\ replayed' = (replayed \/ record # 0) /\ UNCHANGED <<record, attempt, answer>>
Append == /\ pc = "append" /\ record' = attempt /\ pc' = "ack"
          /\ UNCHANGED <<attempt, effects, answer, keys, replayed>>
Ack == /\ pc = "ack" /\ pc' = "done" /\ answer' = record
       /\ UNCHANGED <<attempt, record, effects, keys, replayed>>
Crash == /\ attempt = 1 /\ pc # "done" /\ attempt' = 2 /\ pc' = "lookup"
         /\ UNCHANGED <<record, effects, answer, keys, replayed>>
Next == Lookup \/ Invoke \/ Append \/ Ack \/ Crash
Spec == Init /\ [][Next]_vars
NoRecordedEffectRepeated == ~replayed
RetryKeyStable == effects > 0 => keys = {<<"job-1", 0, "charge">>}
AtMostOneInvocation == effects <= 1
StoredResultReturned == pc = "done" => (record # 0 /\ answer = record)
====
