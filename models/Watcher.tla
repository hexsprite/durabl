---- MODULE Watcher ----
EXTENDS Naturals
VARIABLES generation, stream, timers, probing, stopped, nudges
vars == <<generation, stream, timers, probing, stopped, nudges>>
Init == /\ generation = 0 /\ stream = 0 /\ timers = 0 /\ probing = TRUE
        /\ stopped = FALSE /\ nudges = 0
Open == /\ probing /\ ~stopped /\ generation < 3
        /\ probing' = FALSE /\ generation' = generation + 1 /\ stream' = generation + 1
        /\ nudges' = IF generation = 0 THEN nudges ELSE nudges + 1
        /\ UNCHANGED <<stopped, timers>>
\* An error and a subsequent close can both arrive for the old stream.
Event(g,kind) == /\ g \in 1..generation /\ ~stopped /\ timers = 0
                 /\ (kind = "error" \/ stream = g)
                 /\ timers' = timers + 1 /\ stream' = 0
                 /\ UNCHANGED <<generation, probing, stopped, nudges>>
Fire == /\ timers = 1 /\ timers' = 0 /\ probing' = TRUE
        /\ UNCHANGED <<generation, stream, stopped, nudges>>
Stop == /\ ~stopped /\ stopped' = TRUE /\ timers' = 0 /\ stream' = 0
        /\ UNCHANGED <<generation, probing, nudges>>
Next == Open \/ Fire \/ Stop \/ \E g \in 1..3, kind \in {"error","close"} : Event(g,kind)
Spec == Init /\ [][Next]_vars
SingleTimer == timers <= 1
StoppedIsQuiet == stopped => (stream = 0 /\ timers = 0)
ReconnectNudges == nudges = IF generation = 0 THEN 0 ELSE generation - 1
====
