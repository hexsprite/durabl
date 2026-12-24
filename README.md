# durabl

[![CI](https://github.com/hexsprite/durabl/actions/workflows/ci.yml/badge.svg)](https://github.com/hexsprite/durabl/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/durabl.svg)](https://www.npmjs.com/package/durabl)
[![license](https://img.shields.io/npm/l/durabl.svg)](./LICENSE)

A small durable job queue backed by MongoDB. Atomic claiming, retries, visibility-timeout leases, dedupe keys, optional change-stream push, and opt-in step-level orchestration — no Redis or separate worker service.

> **Status: work in progress.** This is the production job queue I've run inside [Focuster](https://focuster.com) since 2016, just lifted out of the app and decoupled from Meteor. It works and it's tested, but the packaging is young: the API may still shift and the docs are thin in places. Treat `0.x` as "useful, not yet stable."

## Why this exists

Focuster needed a durable queue for calendar sync jobs when Meteor 3 landed and the old `vsivsi:job-collection` package stopped working. I looked at the obvious options first:

- **Temporal.** Full workflow orchestration with deterministic replay. Powerful, and far more machinery than four job types need. It also wants a server to run.
- **DBOS.** Lovely API, durable workflows checkpointed to Postgres. But it's Postgres, and Focuster's system of record is MongoDB. Adding a second datastore to run background jobs is a tax I didn't want to pay.
- **BullMQ.** The default answer in Node land, but it needs Redis. Same objection: new infrastructure for a problem the existing database already solves.
- **Agenda, Keuss, Pulse.** The MongoDB-native options were either stale, archived, or missing features I relied on like priorities and atomic dedupe.

The actual workload is modest: a handful of job types at concurrency 2–16, polling every few seconds, with one hard requirement — **don't run the same user's sync twice at once**, even across a rolling deploy. MongoDB's `findOneAndUpdate` is exactly the primitive that solves atomic claiming, and a unique partial index solves dedupe. So the queue is ~900 lines of TypeScript over the `mongodb` driver instead of a dependency on Redis or a workflow engine.

I stole the good ideas (pluggable backends from Django's task framework, the dedupe-key concept from BullMQ/SQS) and skipped the heavy infrastructure. Base handlers remain job-level durable; multi-step side-effect flows can opt into DBOS-style resume-from-step through `Orchestrator`, without adding another service or datastore.

## Features

- **Atomic claim.** `findOneAndUpdate` claims pending, due jobs by priority. Two workers never claim the same job.
- **Queue-managed leases.** The queue heartbeats each managed run and aborts it if renewal stays unconfirmed through the lease deadline. The reaper returns jobs from dead workers to `pending`.
- **Managed retries.** A successful handler return completes the job. An `Error` retries or fails at `maxAttempts`. `FatalJobError` fails immediately and preserves its cause.
- **Delayed and prioritized scheduling.** `runAt` delays a job. Lower `priority` numbers run first.
- **Dedupe keys, two scopes.** `pending+active` blocks all duplicates. `pending` allows one pending follower behind one active run.
- **Latest-payload coalescing.** `coalesce: 'latest'` replaces the pending follower payload while the active payload stays immutable.
- **Push/poll hybrid.** MongoDB change streams provide fast pickup. The poll loop remains a safety net.
- **Pluggable backends.** `MongoJobQueue` is the production backend. `DummyBackend` records calls. `ImmediateBackend` runs `queue.process` handlers during `enqueue`.
- **Opt-in durable orchestration.** `Orchestrator` journals completed steps and skips them on resume while reusing the queue's claims, leases, and retries.
- **Version-gated startup hooks.** `createVersionGate` runs startup work only for the process carrying the newest version, so an older process that boots after a newer one starts its hooks skips its own.

## Install

```bash
npm install durabl mongodb
```

`mongodb` is a peer dependency — durabl uses your driver instance and version.

## Quickstart

```typescript
import { MongoClient } from 'mongodb'
import { JobQueue, MongoJobQueue } from 'durabl'

const client = await MongoClient.connect(process.env.MONGO_URL!)
const db = client.db('app')

// Create and start the backend. startup() creates the indexes.
const backend = new MongoJobQueue({ db })
await backend.startup()

const queue = new JobQueue(backend)

// Register a managed processor.
queue.process<{ userId: string }>(
  'welcome-email',
  async (job, ctx) => {
    await sendWelcomeEmail(job.data.userId, { signal: ctx.signal })
    ctx.log('welcome email sent')
    // Return to complete the job.
  },
  { concurrency: 4, pollInterval: 5000 },
)

// The dedupe key blocks another pending or active job for this user.
const jobId = await queue.enqueue(
  'welcome-email',
  { userId: 'u_123' },
  { dedupeKey: 'welcome-email:u_123' },
)
if (jobId === null) {
  // A job for this user is already pending or active.
}
```

The queue owns the claim lifecycle. It heartbeats the job while the handler runs.
If renewal stays unconfirmed through the local lease deadline, it aborts `ctx.signal` and suppresses stale terminal writes.
A successful return completes the job. Throw an `Error` to retry the job.
If a terminal write (`complete`, `fail`, `failFatal`) throws, the queue retries it up to five more times, with delays of 200ms doubling each time.
The heartbeat keeps running during the retries.
Retries stop at the local lease deadline or when shutdown aborts the run. After that, the reaper reclaims the job.
A write that returns a result, such as `lease-lost`, is never retried.
Throw `FatalJobError` when another attempt cannot succeed.
`JobContext` contains only `signal` and `log(message)`.

### Change streams (push pickup)

Pass `useChangeStreams: true` to get near-instant pickup instead of waiting for the next poll. This requires a replica set (MongoDB Atlas provides one; a single-node `rs` works for local dev).

```typescript
const backend = new MongoJobQueue({ db, useChangeStreams: true })
await backend.startup() // throws if the server isn't a replica set
```

When push is active, `JobQueue` bumps its default poll interval to 60s and leans on the stream for latency, keeping the poll loop only as a safety net for dropped events and crash recovery.

### Reaper (stuck-job recovery)

A claimed job is a lease. The reaper recovers a job after its visibility timeout expires.
Start the reaper on one process and inspect the immediate recovery:

```typescript
const result = await queue.startReaper()
if (result.status === 'started') {
  reportReaperStartup(result.recovered)
}
```

`recovered` is the number of jobs recovered by the startup sweep. It is `null` if that sweep failed or a waiting restart was stopped before it could sweep.
Periodic sweeps continue after a failed startup sweep. A later call returns `{ status: 'already-running' }`.

Set `visibilityTimeoutMs` in the `JobQueue` constructor. The queue uses this value for managed heartbeats and reaper sweeps.
The maximum is 2147483647 (about 24.8 days), the longest delay a Node timer can hold.
Restarting waits for any previous sweep to finish before beginning a new startup sweep.
The timer does not keep the process alive. `stopReaper()` and `shutdown()` stop it.

`backend.recoverStuckJobs(visibilityTimeoutMs)` remains a low-level API for tests and one-off operations.
Do not schedule it with another timeout value.

By default `MongoJobQueue` stamps every lease, schedule and retention time with the host clock (`Date.now()`), as in 0.5.x.
So fake timers work, and code that writes `runAt` or `claimedAt` with local `Date` agrees with the queue.

If host clocks may differ by more than about 2/3 of `visibilityTimeoutMs`, opt in to the server clock:

```ts
new MongoJobQueue({ db, clock: 'server' })
```

With `clock: 'server'`, call `startup()` on every host, including hosts that only enqueue or only run the reaper. It measures the host's offset from the Mongo server with a `hello` command, and again every five minutes.
An enqueue, claim, retry or reaper sweep that comes before `startup()` measures the offset first, but only `startup()` keeps it fresh.
So a worker whose clock runs behind the reaper's does not look stale while it heartbeats, and a delayed job runs on time whichever host enqueued it.
If a measurement fails, the queue logs a warning and keeps the last offset. If no measurement has succeeded yet, the offset is zero.
The local lease deadline that aborts `ctx.signal` uses only the worker's own clock, so clock skew does not move it either.

Two warnings for `clock: 'server'`:

- Consumer code must not write lease or schedule fields (`runAt`, `claimedAt`, `completedAt`, `failedAt`) with local time. The queue compares them with server time.
- A faked `Date` in tests is not followed. The queue keeps stamping real server time, so a frozen test clock and the queue disagree.

### Retention

Terminal jobs pile up. `backend.cleanupOldJobs()` deletes them in batches and returns the number deleted.
It never touches `pending` or `active` jobs. It is optional on `IJobQueueBackend`, so check for it first.
`MongoJobQueue`, `DummyBackend` and `ImmediateBackend` all implement it.

```typescript
const DAY = 24 * 60 * 60 * 1000

// Number form: completed, failed and superseded jobs older than 7 days.
await backend.cleanupOldJobs(7 * DAY)

// Object form: completed jobs expire; dead letters (failed, superseded) stay.
await backend.cleanupOldJobs({ completedMaxAgeMs: 7 * DAY })

// Object form, with a longer clock for dead letters.
await backend.cleanupOldJobs({ completedMaxAgeMs: 7 * DAY, deadLetterMaxAgeMs: 90 * DAY })
```

With a number, dead letters expire on the same age as completed jobs.
With an object, dead letters are kept unless you set `deadLetterMaxAgeMs` (`null` or omitted keeps them).
`listFailed` and `retry` only see dead letters that still exist.
`batchSize` (default 1000) caps the jobs deleted per round trip.
A negative or non-finite age throws before anything is deleted.

Call it from one process on a timer, for example once an hour.
`MongoJobQueue` ages jobs on its clock (host clock by default, server clock with `clock: 'server'`) and serves both filters from partial indexes.

### Inline execution with coalescing

Use `claimOrEnqueue` when a request must run now and only one run can own a key.
Pass the returned handle to `runClaimed`. Do not manage its lifecycle directly.

```typescript
const handle = await queue.claimOrEnqueue(
  'reschedule',
  { userId, requestedAt: new Date() },
  {
    dedupeKey: `reschedule:${userId}`,
    dedupeScope: 'pending',
    coalesce: 'latest',
  },
)

if (handle) {
  await queue.runClaimed(handle, async (job, ctx) => {
    await reschedule(job.data, { signal: ctx.signal })
  })
}
```

The active payload never changes. If a pending follower exists, `coalesce: 'latest'` replaces its payload.
The replaced payload is gone. If versions 2, 3 and 4 arrive while version 1 runs, only version 4 runs next. Versions 2 and 3 never run, and Durabl writes no log line and emits no event for them.
Only the payload is replaced. The follower keeps the priority, delay and retry options of the request that created it.
Without `coalesce`, the pending follower keeps the first payload. This is the legacy behavior.
Use latest coalescing only when the newest payload makes the older ones useless, such as "recompute this user's schedule". Do not use it for payloads that each carry their own work.

After a successful return, `runClaimed` claims pending jobs with the same type and dedupe key.
If a handler fails but a pending follower already covers its work, Durabl marks the old job `superseded`, runs the follower, then throws the original handler error.
`maxDrains` limits the number of additional claims across both paths. Its default is 10, so one call can run at most 11 jobs.
Set `{ maxDrains: 0 }` to disable follower draining.

`claimOrEnqueue` returns `null` when another job already holds the dedupe slot:

| Scope | Active run exists | Pending follower exists |
| --- | --- | --- |
| `'pending'` | Creates one follower, then returns `null` | Returns `null`. Latest coalescing replaces its payload. Legacy behavior keeps its first payload. |
| `'pending+active'` | Returns `null` without creating a follower | Returns `null` without creating another job. |

The unique partial indexes enforce this result across processes. Do not use a state read as a coordination lock.

A `dedupeKey` names one logical resource, so it may live under only **one** scope at a time.
If the key already has a live (pending or active) job under a different scope,
`enqueue` and `claimOrEnqueue` throw `DedupeScopeConflictError` naming both scopes.
Mongo enforces this across concurrent inserts. A default-scope job occupies both the
active and pending slots for its key. A pending-scope job occupies only its current slot.
Once every job under the key is terminal, the key is free for any scope again.
Note that a key spans job types: two different types using the same key already exclude
each other today, because the dedupe indexes ignore `type`.

On upgrade, `MongoJobQueue.startup()` builds the new unique indexes before dropping
the old ones. If existing live jobs already conflict, Mongo reports a duplicate key
and startup fails. Let the conflicting jobs finish under the previous version, then
retry startup. Terminal history can stay in place.

### Version-gated startup hooks

A rolling deploy runs an old process beside a new one. Startup work that runs on every boot — index creation, `collMod` validators, migrations — reapplies on whichever process boots last. An older process booting after a newer one can silently undo the newer process's schema.

`createVersionGate` fixes the order. It records a version in a singleton Mongo document before that version runs its hooks. A process skips its registered hooks when its own version is older than the record.

```typescript
import { buildTimestampFromFile, createVersionGate } from 'durabl'

const runIfNewest = createVersionGate({
  db,
  version: await buildTimestampFromFile(),
})

runIfNewest(async () => { await reconcileIndexes() })
runIfNewest(async () => { await runMigrations() })

await runIfNewest.run() // once, at the end of startup
```

`buildTimestampFromFile()` stats the running entrypoint (`process.argv[1]` by default) and returns its mtime as epoch milliseconds. Any ordered value works for `version`: a CI run number, a build number, or epoch milliseconds. An unordered value, like a git SHA, does not — the gate cannot tell which of two SHAs is newer. Pass a SHA or image digest as `revision` instead. Durabl records it for debugging, but never compares it.

The gate gives these guarantees when boots overlap:

- **The newer process starts first.** An older process that boots during or after the newer hooks skips all of its own.
- **The older process starts first.** It checks the record again before each hook and stops when a newer version has started. `run()` then returns `ran: false`, with `hooksRun` set to the number of hooks that finished. A hook that is already running cannot be stopped, so that one hook can finish after the newer hooks. If it was the last hook, `run()` returns `ran: true` and logs a warning. Keep each hook short, and register separate hooks for separate work.
- **A process dies during a hook.** A later boot of the same or a newer version runs its hooks. An older version still skips, because the newer hooks may have run in part.
- **A hook throws.** `run()` rejects. It puts back the record it replaced, so an older version that boots afterwards can run its own hooks. It leaves the record alone if another process at the same version also started, because that one may have finished.
- **Two processes have the identical version.** Both run the hooks. Nothing locks between them.

A rollback can still find its hooks skipped after a newer version failed. This happens in these cases:

- The failed version died mid-hook, even if it later restarted and threw.
- Two or more processes at the failed version overlapped, and all of them threw.
- Two newer versions overlapped, and the newest one threw.
- The write that puts the record back also failed, for example because Mongo was unreachable. The gate logs a warning.
- The older version booted while the failing hook was still running.

In the last case, if the record went back, restart the older version. In the others, first check what the newer hooks changed. Then delete the gate's document (`_id: 'default'` in the `versionGates` collection, unless you set `gateId` or `collectionName`) and restart the older version. Its hooks then run.

These guarantees need this gate in every process. During the first rolling deploy from Durabl 0.6.2 or earlier, the old processes do not check again between hooks. If a newer hook throws in that deploy, the record of an old process that finished meanwhile can be lost.

The gate solves ordering, not exclusion. Registered hooks must be idempotent, because they run on every boot of the newest version.

## Testing your jobs

The backend is an interface, so job logic does not need MongoDB in a unit test.

```typescript
import { DummyBackend, JobQueue } from 'durabl'

const backend = new DummyBackend()
const queue = new JobQueue(backend)

await myService.doThing()

expect(backend.jobs).toHaveLength(1)
expect(backend.jobs[0].dedupeKey).toBe('thing:42')
```

`ImmediateBackend` uses the same `queue.process` API as production.
Its `enqueue` call waits until the managed handler finishes.

```typescript
import { ImmediateBackend, JobQueue } from 'durabl'

const backend = new ImmediateBackend()
const queue = new JobQueue(backend)

queue.process('welcome-email', sendWelcomeEmailJob)
await queue.enqueue('welcome-email', { userId: 'u_123' })
```

### Testing orchestrations (`durabl/testing`)

Orchestrator bodies unit-test against the real step machine over an in-memory journal — no queue, no backend, no timers:

```typescript
import { testOrchestration } from 'durabl/testing'

const t = testOrchestration(restartTrial, { data: { userId: 'u1' } })

await t.crashAfter('create-sub') // worker dies right after the step commits
await t.resume()                 // fresh attempt, same journal

expect(stripeMock.createSubscription).toHaveBeenCalledTimes(1) // replayed, not re-run
expect(t.steps.map((s) => s.name)).toEqual(['create-sub', 'sync'])
```

- `crashAfter(name)` — crash after the step's result is journaled; `resume()` skips it.
- `crashBefore(name)` — crash after the side effect but before the journal write; `resume()` re-runs the step. This is the window per-step idempotency keys defend — assert your key dedupes.
- `resumeWith(fn)` — replay the journal against a *different* body; assert it rejects with `NondeterminismError` (or doesn't) to prove a body edit is replay-compatible before it ships.
- `steps`, `logs`, `attempts` — journaled steps (decoded), `octx.log` lines, attempt count.

`octx.now()`/`octx.uuid()` are deterministic by default (fixed bootstrap seed), so step results are snapshot-stable. Serialization guards run on every append — a non-BSON-serializable step result fails the unit test the same way it would fail in production.

## API sketch

```typescript
declare class JobQueue {
  constructor(backend: IJobQueueBackend, logger?: Logger, options?: JobQueueOptions)
  enqueue(type: string, data: unknown, options?: EnqueueOptions): Promise<string | null>
  claimOrEnqueue<T>(type: string, data: T, options?: EnqueueOptions): Promise<JobHandle<T> | null>
  runClaimed<T>(handle: JobHandle<T>, handler: JobHandler<T>, options?: RunClaimedOptions): Promise<void>
  process<T>(type: string, handler: JobHandler<T>, config?: ProcessorConfig): void
  hasOutstanding(type: string, dedupeKey: string): Promise<boolean>
  listFailed(opts?: ListFailedOptions): Promise<Job[]>
  retry(jobId: string): Promise<boolean>
  getStats(type?: string): Promise<QueueStats>
  startup(): Promise<void>
  startReaper(intervalMs?: number): Promise<StartReaperResult>
  stopReaper(): void
  shutdown(timeoutMs?: number): Promise<void>
  installSignalHandlers(options?: { signals?: NodeJS.Signals[]; timeoutMs?: number }): () => void
  get draining(): Promise<void> | null
}

type JobHandler<T> = (job: Job<T>, ctx: JobContext) => void | Promise<void>
declare class FatalJobError extends Error {
  constructor(message: string, options?: ErrorOptions)
}


interface JobContext {
  signal: AbortSignal
  log(message: string): void
}

interface RunClaimedOptions {
  maxDrains?: number // additional same-key claims. default 10
}

interface ProcessorConfig {
  concurrency?: number
  pollInterval?: number
  heartbeatIntervalMs?: number
}

interface EnqueueOptions {
  priority?: number
  delay?: number
  maxAttempts?: number
  dedupeKey?: string
  dedupeScope?: 'pending' | 'pending+active'
  coalesce?: 'latest'
  backoff?: 'exponential' | 'fixed'
  backoffDelay?: number
  backoffMaxDelay?: number
}

type StartReaperResult =
  | { status: 'started'; recovered: number | null }
  | { status: 'already-running' }

interface JobHandle<T> extends Job<T> {
  status: 'active'
  complete(): Promise<CompleteJobResult>
  fail(reason: string): Promise<FailJobResult>
  failFatal(reason: string): Promise<FailFatalJobResult>
  heartbeat(): Promise<'applied' | 'lease-lost'>
  release(): Promise<ReleaseJobResult>
  log(message: string): void
}

type AlreadyTerminalJobResult = {
  status: 'already-terminal'
  terminalStatus: 'completed' | 'failed' | 'superseded'
}

type CompleteJobResult =
  | { status: 'completed' }
  | AlreadyTerminalJobResult
  | { status: 'lease-lost' }
  | { status: 'not-found' }

type FailJobResult =
  | { status: 'retry-scheduled' }
  | { status: 'failed-terminal' }
  | { status: 'superseded' }
  | AlreadyTerminalJobResult
  | { status: 'lease-lost' }
  | { status: 'not-found' }

type FailFatalJobResult =
  | { status: 'failed-terminal' }
  | AlreadyTerminalJobResult
  | { status: 'lease-lost' }
  | { status: 'not-found' }

type ReleaseJobResult =
  | { status: 'released' }
  | { status: 'superseded' }
  | AlreadyTerminalJobResult
  | { status: 'lease-lost' }
  | { status: 'not-found' }

interface QueueStats {
  pending: number
  active: number
  completed: number
  failed: number
  superseded: number
  oldestPendingRunAt: Date | null
  oldestPendingLagMs: number
}
```

Handlers receive a plain `Job` and a `JobContext`. They never receive lifecycle methods.
`JobHandle` is a low-level migration and backend integration API.
Pass a direct handle to `runClaimed` for normal application work.

### Lifecycle results and terminal receipts

You need this section only if you call `JobHandle` methods yourself. For managed runs, the queue handles these results.

A terminal write can succeed in Mongo while its reply is lost.
So `MongoJobQueue` stores a **terminal receipt** in the same write: the result, filed under the claim token and the operation.
If you repeat the same call on the same handle, you get the first result back, not a false `lease-lost` or `already-terminal`.
Receipts live on the job document. They survive later claims, and they go when the job is deleted.
The in-memory backends keep no receipts, so a repeated `complete()` there returns `already-terminal`.

`complete()`, `fail()`, `failFatal()` and `release()` are the terminal writes.
If one throws, repeat it. If it returns, the answer is final:

- **`already-terminal`**: the job is already finished. `terminalStatus` says how. Do nothing more.
- **`lease-lost`**: this claim no longer owns the job. The job is live, and another worker may be running it. Stop your side effects. Do not retry the write, and do not enqueue the job again.
- **`not-found`**: the job document is gone. Retention deletes only terminal jobs, so either the job finished and expired, or something cleared the collection. Stop and log it. There is nothing left to update.

`heartbeat()` is different. It returns `applied` or `lease-lost`, and it does not say why the lease is gone.
There, `lease-lost` also covers a job that is finished, failed or deleted. Stop your side effects, then read the job if you need to know what happened to it.

In a managed run, the first check that finds the problem decides the event:

- If a heartbeat finds that the claim no longer holds the job, for any reason, the queue aborts `ctx.signal` and emits `lease-lost`. The same happens if no heartbeat is confirmed for a full `visibilityTimeoutMs`, if `complete()`, `fail()` or `failFatal()` returns `lease-lost`, or if an orchestration step finds the claim gone when it saves its result.
- If a terminal write returns `already-terminal` or `not-found`, that result emits no event.

Do not use `lease-lost` events as an exact count of lost runs. A run can end with no event, and a run whose terminal write outlasts its lease can emit `lease-lost` twice.

### Outstanding state

`hasOutstanding(type, dedupeKey)` reports whether a matching job is pending or active.
The result is advisory because another process can change the state immediately.
Use it for health checks, status displays, and diagnostics.
Do not use it for check-then-enqueue coordination. Dedupe writes provide that guarantee.

### Injected queue or global helpers

The examples above build a `JobQueue` and pass it to the code that needs it.
The global helpers keep one backend and its options in module state, for code that cannot receive a queue.

| | Injected `new JobQueue(backend)` | Global helpers |
| --- | --- | --- |
| Which queue you get | The one you pass | `getDefaultQueue()`: one shared queue. `createJobQueue()`: a **new** one on each call. |
| Options | Set in the constructor | Captured by `setGlobalBackend`. `createJobQueue` can override them. |
| In tests | Pass a queue with a test backend | Wrap the test in `withGlobalQueue` |

Processors, the reaper, signal handlers and the shutdown drain belong to one `JobQueue` instance, not to the backend.
If you call `process()` on a queue from `createJobQueue()`, then `getDefaultQueue().installSignalHandlers()` does not drain it. Keep a reference to each queue that runs processors, and shut each one down.
`shutdown()` also shuts down the backend. With change streams on, that stops push for every queue that shares the backend, so shut those queues down together.
Calling `setGlobalBackend` again replaces the default queue but does not shut down the old one.

### Global queue configuration

`setGlobalBackend` captures the backend, logger, and queue options for the default queue.
`createJobQueue` uses that configuration and applies explicit overrides.

```typescript
interface JobQueueOptions {
  visibilityTimeoutMs?: number
  onJobEvent?: JobEventSink
}

type GlobalQueueOptions = JobQueueOptions & { logger?: Logger }

function setGlobalBackend(
  backend: IJobQueueBackend,
  options?: GlobalQueueOptions,
): void

function getDefaultQueue(): JobQueue

function createJobQueue(
  backend?: IJobQueueBackend,
  overrides?: GlobalQueueOptions,
): JobQueue

function withGlobalQueue<T>(
  backend: IJobQueueBackend,
  callback: () => T | Promise<T>,
): Promise<T>
function withGlobalQueue<T>(
  backend: IJobQueueBackend,
  options: GlobalQueueOptions,
  callback: () => T | Promise<T>,
): Promise<T>

setGlobalBackend(backend, {
  logger,
  visibilityTimeoutMs: 300_000,
  onJobEvent,
})

const defaultQueue = getDefaultQueue()
const workerQueue = createJobQueue()
const otherQueue = createJobQueue(otherBackend, {
  visibilityTimeoutMs: 60_000,
})
```

Use `withGlobalQueue` for a temporary global scope:

```typescript
await withGlobalQueue(testBackend, { logger: testLogger }, async () => {
  await getDefaultQueue().enqueue('test-job', {})
})
```

Pass the callback as the second argument to use default queue options.

`withGlobalQueue` rejects overlapping scopes.
It restores the exact prior backend, options, and queue objects.
It shuts down only the temporary queue.

### Metrics

`getStats()` is a point-in-time gauge; `onJobEvent` is the stream. Pass it a
sink and you get counters and histograms without parsing logs:

```typescript
const queue = new JobQueue(backend, logger, {
  onJobEvent: (e) => {
    switch (e.kind) {
      case 'completed':
        statsd.timing('jobs.duration', e.durationMs, { type: e.type })
        statsd.increment('jobs.completed', { type: e.type })
        break
      case 'failed':
        // `terminal` is the distinction worth charting: a flaky job that
        // recovers on retry is not an incident, a give-up is.
        statsd.increment(e.terminal ? 'jobs.dead' : 'jobs.retried', {
          type: e.type,
        })
        break
      case 'superseded':
        statsd.increment('jobs.superseded', { type: e.type })
        break
      case 'lease-lost':
        statsd.increment('jobs.lease_lost', { type: e.type, op: e.op })
        break
      case 'reaper-recovered':
        statsd.gauge('jobs.reaper.recovered', e.handled)
        if (e.saturated) statsd.increment('jobs.reaper.saturated')
        break
    }
  },
})
```

Kinds: `claimed`, `completed`, `failed`, `superseded`, `fail-fatal`,
`lease-lost`, `reaper-recovered`, `reaper-error`, and `shutdown-released`.
The sink is synchronous and fire-and-forget. A sink error does not affect the job.

Don't build dashboards by matching durabl's log messages. Those strings are not
an API and will change.

### Deployment: drain on SIGTERM

Install the signal handlers, or call `shutdown()` from the host shutdown hook:

```typescript
queue.installSignalHandlers({ timeoutMs: 20_000 })
```

`shutdown()` fences new claims and managed runs before it snapshots active work.
`claimOrEnqueue()` and `runClaimed()` reject after shutdown starts. If a backend claim loses the race, Durabl releases or supersedes it before rejecting.
Shutdown waits for in-flight claims and managed runs until the timeout. It then aborts each remaining `ctx.signal` and stops its heartbeat.
It releases each remaining claim to the due pending queue without consuming an attempt: `release()` gives the claim's attempt back, so `attempt` returns to its value before the claim.
A claim never starts a pending job with `attempt >= maxAttempts`. It fails that job as `retries-exhausted` and takes the next one.
If a pending follower blocks release, shutdown marks the old claim `superseded` because the follower already preserves the work.
Release writes have a separate one-second bound, and so does closing the backend, so a broken backend cannot block shutdown. A release that throws is retried inside that bound.

The timeout must fit inside the platform kill deadline.
If the platform sends `SIGKILL` after 30 seconds, use a timeout of less than 28 seconds, because those two bounds can add two seconds.

A repeated signal during the drain is logged, and the drain finishes. Durabl then removes its listeners and sends that signal to the process again.
So a framework that re-raises the signal to exit, such as NestJS with `enableShutdownHooks()`, still exits, but only after the drain.
Code that awaits `queue.draining` starts before the signal is sent, but the signal can end the process before asynchronous work there finishes. If you close clients there, keep your own listener for that signal until you are done.
`installSignalHandlers` does not call `process.exit()`.
Await `queue.draining`, or call `shutdown()` from the host lifecycle.
The returned uninstall function removes only the listeners that Durabl added.

### What to alert on

Alert on **`oldestPendingLagMs`**, not on `pending`.

Depth cannot tell a healthy queue from a stuck one. A backlog of 5 that has been
waiting 40 minutes is an incident; a backlog of 5000 draining fast is normal
Monday-morning traffic. Lag distinguishes them, and it is the metric that goes
red for every cause worth waking up for — dead workers, a wedged handler, a
processor that was never registered, a poll loop stalled behind contention.

```typescript
const { pending, oldestPendingLagMs } = await queue.getStats('pushSync')
if (oldestPendingLagMs > 5 * 60_000) pageSomeone({ pending })
```

Jobs scheduled for the future are excluded on purpose: something deliberately
delayed until next week is scheduled, not late. Counting it would peg the metric
permanently red, and a metric that is always red is one nobody looks at.

## Durable orchestration (step-level resume)

Job-level durability retries a crashed handler **from the top**. For multi-step side-effect flows (billing, provisioning) that's a double-charge waiting to happen. The opt-in `Orchestrator` adds DBOS-style **step-level** durability: completed steps are journaled on the job document and *skipped* on resume, so a crash re-runs only the unfinished tail.

It's a thin layer over `JobQueue` — an orchestrator is just a job type. The atomic-claim primitive is untouched. Requires a journal-capable backend (`MongoJobQueue`, or `DummyBackend` in tests; `ImmediateBackend` is rejected because it runs jobs inline).

```typescript
import { Orchestrator, NonRetryable } from 'durabl'

const orch = new Orchestrator(queue) // queue's backend must be journal-capable

orch.define<{ userId: string }>('restart-trial', async (job, octx) => {
  const { userId } = job.data

  // Each octx.step runs once, is journaled, and returns the cached result on resume.
  const existing = await octx.step('load-sub', () => getCurrentSubscription(userId))
  if (existing && !isExpired(existing.status)) {
    throw new NonRetryable(`bad state: ${existing.status}`) // terminal, no retry
  }

  // Idempotency key is passed INTO the step fn. Default is jobId-scoped; override
  // at the call site for an entity-scoped key (a *different* job for the same user
  // must not mint a 2nd customer).
  const customerId = await octx.step(
    'ensure-customer',
    ({ idempotencyKey }) => ensureStripeCustomer(userId, { idempotencyKey }),
    { idempotencyKey: `${userId}:customer` },
  )

  // Entity-scoped too. The enqueue dedupeKey releases on terminal failure, so a
  // later request is a *different* job; a jobId-scoped key would double-charge.
  const sub = await octx.step(
    'create-sub',
    ({ idempotencyKey }) =>
      stripe.createSubscription(customerId, { plan: 'basic', idempotencyKey }),
    { idempotencyKey: `${customerId}:sub-create:basic` },
  )

  octx.log(`restarted trial with subscription ${sub.id}`)
})

// Enqueue is unchanged — the entity-scoped dedupeKey collapses double-clicks first.
await queue.enqueue('restart-trial', { userId }, { dedupeKey: `restart-trial:${userId}` })
```

`OrchestratorContext`:

```typescript
interface OrchestratorContext {
  // Memoized, journaled step. Idempotency key passed in; override via opts.
  step<R>(name, fn: (keys, signal: AbortSignal) => Promise<R>, opts?: {
    idempotencyKey?: string
    timeoutMs?: number   // positive finite per-step cap; default = visibilityTimeoutMs
  }): Promise<R>

  // Both backed by ONE journaled bootstrap record ({ startedAt, seed }), captured
  // lazily on the run's first use and read back on resume.
  now(): number          // frozen at the FIRST attempt's start (not enqueue time); identical on every resume
  uuid(label: string): string  // derived from the journaled seed + label; stable across resume (NOT for secrets)
  log(message: string): void
  // Escape hatch; auto-heartbeat already runs. 'lease-lost' means this claim no
  // longer holds the job. The run signal aborts and the next step() throws.
  heartbeat(): Promise<'heartbeated' | 'lease-lost'>
  // Run-level abort: fires on lease loss, maxDurationMs breach or queue
  // shutdown. step() refuses to start once aborted; thread it into long
  // non-step work.
  signal: AbortSignal
}
```

Guarantees and limits worth knowing:

- **At-least-once steps, not exactly-once.** A crash in the window between a step fn returning and its journal append committing re-runs that step. Close it on dangerous steps with the provided idempotency key (Stripe et al. dedupe on it) or a `dedupeKey` on enqueue.
- **Determinism on the control path.** Only `await` `octx.*` (or `Promise.all`/`allSettled` over steps) in the orchestrator body; do live reads / `Date.now()` / randomness *inside* a step. The optional `durabl/eslint` rule enforces this; the divergence detector (a changed step name at a journaled seq → fatal `NondeterminismError`) is the runtime backstop.
- **Auto-managed lease.** `JobQueue` heartbeats an orchestration like any other managed run, by default at a third of the queue's reaper timeout (`visibilityTimeoutMs`, the single source of truth). `stepTimeoutMs` and `maxDurationMs` keep a hung step from heartbeating forever. When a heartbeat comes back `'lease-lost'` (this claim no longer holds the job), or no heartbeat is confirmed for a full `visibilityTimeoutMs`, the queue stops heartbeating and `octx.signal` aborts — the orphaned body throws `LeaseLostError` at its next `step()` boundary instead of firing side effects. The wrapper catches it and the run stops with no terminal write, so a body that catches errors should rethrow it and treat it as a handoff, not a failure.
- **Timeout overrides stay bounded.** `step(..., { timeoutMs })` requires a positive finite value. Invalid overrides fail terminally with `InvalidStepTimeout`; they cannot silently turn a bounded orchestration into an infinite one.
- **Journal lives on the job doc**, inside Mongo's 16MB budget. Return ids/refs, not whole payloads; an oversized journal fails with a clear `JournalTooLarge`. Treat journaled results as sensitive (don't journal secrets). `logs[]` shares the document but not the budget — it's bounded to the newest `maxLogEntries` (default 1000, each message clipped at `maxLogMessageBytes`), so log volume can neither trip a spurious `JournalTooLarge` nor grow the document to the point where the write that marks a job failed no longer fits.

Full design and rationale: [`docs/orchestrator-spec.md`](docs/orchestrator-spec.md).

## Running the tests

```bash
npm install
npm test
```

The Mongo-backed suites spin up an in-memory single-node replica set via [`mongodb-memory-server`](https://github.com/typegoose/mongodb-memory-server) (the first run downloads a `mongod` binary). To test against a real cluster instead, point it at one:

```bash
MONGO_URL="mongodb://localhost:27017/?replicaSet=rs0" npm test
```

The change-stream suite self-skips if `MONGO_URL` points at a standalone (non-replica-set) server.

## Operating it

**Run the reaper on one process.** Await `queue.startReaper()` and inspect the immediate recovery result.
Without a reaper, a dead worker can hold a dedupe key forever.
Several reapers are safe because sweeps are idempotent, but they add redundant work.

**Configure the visibility timeout in one place.** Set `visibilityTimeoutMs` on `JobQueue`.
The queue sizes managed heartbeats from this value and passes it to `startReaper()`.
Do not schedule `backend.recoverStuckJobs(...)` with another value.

**Enqueue everywhere, process where intended.** Construct the backend and call `startup()` on every instance that enqueues jobs.
Call `process()` only on worker instances.

**Return or throw from handlers.** A successful return completes the job.
An `Error` schedules a retry or terminal failure. `FatalJobError` records a terminal failure immediately.
Use `ctx.signal` to stop external work after shutdown or lease loss.

**Find what died, tell poison from flaky, replay it.** Terminal `failed` jobs carry a
`failureKind`: `retries-exhausted` (flaky — self-healing after a fix), `fatal`
(poison payload — needs a human), or `stalled` (the reaper gave up on a dead worker).
Classify structurally; never substring-match `failReason`.

```typescript
const poison = await queue.listFailed({ failureKind: 'fatal', limit: 50 })
for (const job of poison) {
  // alert on it, inspect job.failReason …
}

// After fixing the underlying bug:
await queue.retry(job.id) // back to pending at attempt 0
```

`retry()` returns `false` if the job is not terminal-failed or if replaying would
collide with a live job under the same dedupe key. `getStats().failedByKind`
breaks the failed count down by kind so a dashboard can chart poison separately
from flaky.

**Drain on SIGTERM.** A bounded shutdown releases managed claims that exceed the grace period.
This prevents a deploy from leaving those claims active until the visibility timeout.

**Turning on change streams changes pickup latency for scheduled jobs.** With
push active the poll interval becomes a 60s safety net, so a job with a future
`runAt` can fire up to 60s late. Fine for most work; surprising if you were
relying on the 5s default.

## Further reading

- [`docs/orchestrator-spec.md`](docs/orchestrator-spec.md) — the full design of
  the durable-execution layer: why resume-from-step rather than replay, step
  identity, journal write semantics and lease fencing, the failure taxonomy, and
  what is deliberately deferred.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — test setup, the chaos and property
  harnesses, and the invariants that are not up for casual change.
- [`CHANGELOG.md`](CHANGELOG.md)
- [`docs/migrating.md`](docs/migrating.md) — upgrade steps for releases that
  break something.
- [`examples/quickstart.mjs`](examples/quickstart.mjs) — runnable end-to-end.

## What this is not

- Not a workflow engine by default — base `JobQueue` handlers retry from the top. Step-level resume is available as the opt-in [`Orchestrator`](#durable-orchestration-step-level-resume) layer (journaled steps, skipped on resume), but there are no timers, signals, or fan-out combinators yet (deferred — see the spec).
- Not multi-datastore. MongoDB only, for now. The backend interface would accommodate a Postgres implementation (`FOR UPDATE SKIP LOCKED` maps cleanly), and that may land later.
- Not battle-tested as a standalone package. The *queue* has years of production behind it; the *npm package* does not. File issues.

## License

MIT © Jordan Baker
