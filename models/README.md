# Durabl protocol models

From the repository root, run the bounded safety checks and three expected counterexamples with Everystate 0.4.6.

```sh
npm exec --yes --package=everystate@0.4.6 -c 'node models/check.mjs'
```

To see the individual states of the historical reaper failure, run the checker directly. Exit 12 indicates that it found the expected invariant violation.

```sh
cd models
npx --yes --package=everystate@0.4.6 -- everystate -config LeaseHistorical.cfg Lease.tla
```

| Model | Implementation and scope |
| --- | --- |
| Lease | `MongoJobQueue.recoverStuckJobs`, heartbeat and fenced completion. One job, two successive claim tokens, one reaper, four clock ticks and a visibility timeout of one tick. Claims and heartbeats use one monotonic clock. A sweep holds its cutoff and observed attempt between reading and writing; clock skew and overlapping sweeps are outside this model. The late-completion check witnesses the original claimant finishing after the reaper marks its exhausted job failed. |
| Lifecycle | Mongo claim, fenced failure, fatal failure, release, completion and manual retry. Two attempts, three tokens and an optional same-key follower. Abstracts each operation to its applied outcome. Delay, retention, legacy unfenced writes and index collisions during manual replay are outside this model. |
| Receipts | Mongo terminal update and receipt lookup. Two claims can issue completion or release, lose an acknowledgment, and retry after reclaim. Receipt identity includes both token and operation. Error classification and retry timing are abstracted. |
| Coalescing | Latest payload for one type and key in pending scope. Two callers race with the consumer. Replace, active insert, follower upsert and follower claim are separate atomic writes. Active and pending slots encode the unique Mongo indexes. The model covers successful writes and abstracts duplicate upsert retries and retry exhaustion. |
| Admission | Per-type slot reservation before an await, inline waiter handoff, and the managed-run admission check at shutdown. Two callers share one slot. Release abstracts empty claims, settled runs and shutdown cleanup. It checks admission and capacity, independently of the shutdown grace timer. |
| Replay | One journaled step and a single crash/restart. A crash can land before the external call, between the effect and durable append, or before the append acknowledgment. The negative check witnesses two invocations with a stable default key. External service deduplication is the caller's responsibility. |
| Watcher | One change-stream watcher, up to three successful opens, errors, close events, reconnect timers and a stop during the probe. Checks timer uniqueness, cleanup on stop and one catch-up dispatch per successful reopen. Probe success is abstracted; delivery to each processor and polling latency are outside the model. |

Each module checks its own reachable states. Mongo single-document atomicity and index enforcement are assumptions. The checks establish safety within these bounds; the Mongo integration tests exercise the actual driver and query filters. Deadlock checking is disabled because stopped protocols and exhausted model bounds are valid endpoints.

The lease checks correspond to the [mid-sweep heartbeat regression](../test/MongoJobQueueReaperFence.test.ts) and the [same-token and stale-token completion tests](../test/OrchestratorMongo.test.ts). The other implementation checks include [receipt retries](../test/MongoJobQueueManaged.test.ts), [follower replacement during claim](../test/MongoJobQueueLatest.test.ts), [shutdown](../test/JobQueueShutdown.test.ts), [replay](../test/TestOrchestration.test.ts) and [change streams](../test/MongoJobQueueChangeStream.test.ts).
