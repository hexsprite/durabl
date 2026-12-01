# Durabl protocol models

From the repository root, run the bounded safety checks, implementation traces and three expected counterexamples with Everystate 0.4.6.

```sh
npm run build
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

## Keeping models and code in sync

The Node 22 CI job builds the library and runs every model on each pull request. A sibling `<Model>.trace.mjs` adapter runs the built JavaScript, records action names and observable state from the implementation, and returns those observations to `everystate conform`. Each observation must match the next model transition. A conformance failure includes the first observation the spec cannot match.

When changing a modeled protocol, exercise the changed transition through a public entry point and record its observable result in the adapter. Keep nondeterministic choices, time bounds, and unobserved state explicit. Historical configurations check that an intentionally broken protocol still produces the expected violation. An additional `.cfg` declares its module, verdict type and property name in a `\* expect:` comment.

Each of the seven model configurations requires its trace adapter. Removing a required adapter fails the check.

| Adapter | Observed implementation scenario |
| --- | --- |
| Lease | A worker heartbeats after the Mongo reaper reads an expired job and before its recovery write. |
| Lifecycle | Release a claim, reclaim and fail it, manually retry it, then supersede it when its pending follower covers a later failure. |
| Receipts | Discard a release acknowledgment, reclaim with a new token, then retry the old release and complete the new claim. Observe the Mongo receipts and returned results. |
| Coalescing | Insert a pending follower, replace its payload, finish the active job and claim the replacement. Observe the stored payloads after each Mongo write. |
| Admission | An inline handler holds the single slot while another caller waits. Shutdown cancels the waiter and the running handler releases the slot. |
| Replay | Interrupt a step after its journal append. Resume through the built orchestration test harness and observe the invocation count, idempotency key and returned result. |
| Watcher | Interrupt a live Mongo change stream with an error and close event. Observe the reconnect timer, the new stream, the catch-up notification and shutdown. |

Each trace checks one ordering. The bounded model checks and existing integration tests cover additional cases.
