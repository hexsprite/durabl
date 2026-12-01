---- MODULE ReaperRestart ----
EXTENDS Naturals
\* Three successive starts of one queue, one tick per callback. Stop cancels
\* timers but an in-flight backend call can still finish. The .trace.mjs
\* adapter records public start/stop calls and actual backend entry/exit.
CONSTANT Fenced
VARIABLES current, generation, phase, busy
vars == <<current, generation, phase, busy>>
Init == /\ current = 0 /\ generation = 0 /\ busy = 0
        /\ phase = [g \in 1..3 |-> "idle"]
Start == /\ current = 0 /\ generation < 3
         /\ (Fenced \/ (\A g \in 1..3 : phase[g] # "runningStartup"))
         /\ generation' = generation + 1 /\ current' = generation + 1
         /\ phase' = [phase EXCEPT ![generation + 1] = "startup"]
         /\ UNCHANGED busy
Stop == /\ current # 0 /\ current' = 0
        /\ phase' = IF phase[current] \in {"runningStartup","runningPeriodic"} THEN phase
                    ELSE [phase EXCEPT ![current] = "idle"]
        /\ UNCHANGED <<generation, busy>>
Begin(g) == /\ phase[g] \in {"startup", "timer"} /\ current # 0
            /\ (~Fenced \/ (g = current /\ busy = 0))
            /\ busy' = busy + 1 /\ phase' = [phase EXCEPT ![g] = IF phase[g] = "startup" THEN "runningStartup" ELSE "runningPeriodic"]
            /\ UNCHANGED <<current, generation>>
End(g) == /\ phase[g] \in {"runningStartup","runningPeriodic"} /\ busy' = busy - 1
          /\ phase' = [phase EXCEPT ![g] =
                IF current # 0 /\ (~Fenced \/ current = g) THEN "timer" ELSE "idle"]
          /\ UNCHANGED <<current, generation>>
Next == Start \/ Stop \/ \E g \in 1..3 : Begin(g) \/ End(g)
Spec == Init /\ [][Next]_vars
Serialized == busy <= 1
OnlyCurrentTimer == \A g \in 1..3 : phase[g] = "timer" => g = current
====
