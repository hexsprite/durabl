# Changelog

All notable changes to this project are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

While the version is `0.x`, breaking changes ship in minor releases and are
called out under **BREAKING** below.

## [Unreleased]

### Fixed

- An orchestration that finds its lease gone, when it saves a step or calls `octx.heartbeat()`, is no longer recorded as `completed`. Before, a job marked failed while a step was in flight could end as `completed`, with its later steps never run and its `failReason` erased. This affected every release since 0.3.0. The run now stops with a `lease-lost` event, also when the body returns normally or collects step errors with `Promise.allSettled`. If the body throws an error of its own instead, the job still stays failed, but there is no `lease-lost` event.
- When a step append finds that the lease is lost, `octx.signal` aborts and parallel branches stop at their next step.
- An orchestration step that throws a `LeaseLostError` from another job fails and retries as usual.
- In CommonJS, errors thrown by `durabl/testing` are now `instanceof` the error classes that `durabl` exports.
- `import durabl from 'durabl/eslint'` has the correct type under `nodenext` module resolution. Each entry point now ships separate types for `import` and `require`. If your TypeScript project passes durabl objects between ESM and CommonJS files, import durabl from one format, or it no longer compiles.
- The quickstart example runs again: it no longer calls the removed `ctx.complete()`, and it exits non-zero if its jobs do not complete.
- `shutdown()` waits, inside its timeout, for claims already sent to the backend and releases any job they return. Before, it could resolve first, and a host that then closed its Mongo client left the job `active` with an attempt spent until the reaper ran.
- A job enqueued while a worker's claim was coming back empty is picked up at once. Before, it could wait for the next poll, up to 60s with change streams on.
- With change streams on, a worker claims jobs that were already waiting as soon as its processor registers, and again when the stream opens. Before, they could wait up to 60s. An `onJobAvailable` listener now also gets the empty-string catch-up type on the first open, not only on a reconnect.
- When a claim started by an enqueue or a change-stream event fails, the worker retries after the error backoff (1s at first). Before, it waited for the next poll.
- After a database outage, an idle worker returns to its normal poll interval as soon as a claim gets an answer. Before, it kept the outage backoff, up to 60s, until it claimed a job. A burst of failed claims now counts as one failure when the backoff grows.
- After a change stream reconnects, each processor fills all its free slots. Before, it started one job.
- An async `onJobEvent` sink that rejects is logged as a warning. Before, it raised an unhandled rejection, which ends the process by default.
- With `installSignalHandlers`, a second SIGTERM or SIGINT during the drain is logged and the drain finishes. Before, a repeat of the same signal killed the process in the middle of a job. After the drain, Durabl sends that signal to the process again, so a framework that re-raises SIGTERM to exit (NestJS `enableShutdownHooks`) still exits.
- `shutdown()` waits at most one second for the backend to close. Before, it could hang while Mongo did not answer.
- With `clock: 'server'`, an enqueue, claim, retry or reaper sweep made before `startup()` measures the server clock first. Before, on a host with a skewed clock, a job could run early, wait too long, or run twice at once.
- `JobQueue` rejects a `visibilityTimeoutMs` above 2147483647 (about 24.8 days). Before, such a value aborted every run about 1ms after its claim.
- `createVersionGate()` now records its version before the hooks run, so an older process that boots while newer hooks are running skips its own. An older process that started first stops before its next hook and returns `ran: false`. The stored `version` now means that version started its hooks, not that it finished them. A process killed in the middle of a hook leaves its version recorded, so older versions then skip their hooks. If a hook throws, the record it replaced is put back, unless another process at the same version also started. The README says how to recover if a rollback is still locked out.
- `createVersionGate()` rejects if the stored version is not a number. Before, it ran the hooks and never recorded the new version.
- If an orchestrator step callback throws before it returns a promise, its step signal no longer receives a late timeout abort, and the step stops listening for run aborts.
- Manual retries in `DummyBackend` and `ImmediateBackend` follow Mongo's dedupe rules and block duplicate enqueues while the retried job holds the slot.
- Mongo workers pick up due jobs even when many higher-priority followers are waiting on active runs.
- Orchestration retries preserve step results that contain the internal void marker as ordinary data.
- Restarting the reaper during a recovery sweep waits for that sweep to finish and uses only the new interval.
- Mongo now enforces one live dedupe scope per key even when the first producers race. On upgrade, existing conflicting live jobs must finish before the new unique indexes can be built.
- Mongo jobs with no dedupe key report `dedupeKey` and `dedupeScope` as `undefined`, as the `Job` type says, instead of `null`.
- `DummyBackend` and `ImmediateBackend` copy job payloads, so a later change by the producer or the handler no longer alters the stored job. Tests that shared a payload object with a handler must assert another way. Class instances and functions inside a payload are still shared.
- `DummyBackend` and `ImmediateBackend` now leave the same fields as Mongo after each transition. Retries carry the last `failReason`, completed jobs keep no failure fields, `retry()` clears the old claim, jobs with no attempts left say why they failed, and superseded jobs use Mongo's reason text. `DummyBackend.findOne()` also returns `completedAt` and the failure fields.
- The Mongo reaper no longer stops at a job whose recovery write is rejected. It logs the job id and recovers the rest. A sweep still throws if every write is rejected or the connection is lost.
- Calling `startup()` more than once on one `MongoJobQueue` opens a single change stream, and `shutdown()` closes it.
- Mongo `hasOutstanding()` looks the dedupe key up directly, so its cost does not grow with the backlog. Before, it read every pending and active job of the type. An empty dedupe key has no such lookup and still reads the jobs of the type.

## [0.6.2] - 2026-11-17

### Added

- `LeaseLostError` is exported from the package root. `ctx.step` throws it
  when another worker has reclaimed the job, so consumers can match it with
  `instanceof` instead of comparing `err.name`.

### Fixed

- In-memory backends match production retry spacing and journal lease renewal.
  DummyBackend also respects priority and runAt when claiming, and
  ImmediateBackend leaves unhandled jobs pending instead of active forever.

## [0.6.1] - 2026-11-06

### Fixed

- 0.6.0 made the Mongo server clock unconditional. That broke processes that
  fake `Date` (for example sinon fake timers in tests) or write job times
  themselves: the queue's times no longer followed the process clock, so a
  timed-out job was reclaimed at once. The server clock is now opt-in with
  `new MongoJobQueue({ db, clock: 'server' })`. The default is the host clock,
  as in 0.5.x. Use `'server'` if host clocks may differ by more than about 2/3
  of `visibilityTimeoutMs`.

## [0.6.0] - 2026-11-06

### BREAKING

- Node 22 is now the minimum (`engines.node: >=22`). Node 20 reached end of
  life in April 2026. The build targets Node 22, and CI tests 22, 24 and 26.
- `MongoJobQueue.batchHeartbeat()` is removed. It extended leases without a
  claim token, so a dead worker could extend the lease of the job's new owner.
  Nothing in durabl called it. Use the fenced `heartbeat()` on each claimed
  job, which `JobQueue` already does for managed runs.
- `cleanupOldJobs()` now throws on a negative or non-finite age. Before,
  `cleanupOldJobs(-1)` deleted every terminal job. Pass `0` for that.

### Fixed

- Clock skew between hosts no longer runs a job twice. `MongoJobQueue` now
  takes lease and schedule times (`claimedAt`, `runAt`, `completedAt`,
  `failedAt`, the reaper cutoff and the cleanup cutoff) from the Mongo server
  clock. Each host measures its offset with `hello` in `startup()` and every
  five minutes after. Before, each host used its own clock: if a worker ran
  behind the reaper by more than about 2/3 of `visibilityTimeoutMs`, the reaper
  reclaimed the worker's live job and a second worker ran it. A delayed job also
  fired early or late by the enqueuing host's skew. The local lease deadline in
  `JobQueue` now times from the local claim, so it does not move with skew.
- A lost acknowledgement no longer reruns a handler that already succeeded. When
  a managed lifecycle write (`complete`, `fail`, `failFatal`, or the shutdown
  `release`) throws, the queue now retries it with exponential backoff (200ms,
  doubling, five retries at most). Before, one network blip or primary stepdown
  left the job `active` until the reaper reclaimed and reran it. The heartbeat
  keeps renewing the lease during the retries. Retries stop at the local lease
  deadline or when shutdown aborts the run. A write that returns a result, such
  as `lease-lost`, is never retried. Each retry logs a warning.
- A retried lifecycle write no longer reports `lease-lost` when its first
  attempt already applied. Before, if the ack of `fail`, `failFatal`, `release`
  or `complete` was lost, the retry missed the claim filter and `MongoJobQueue`
  returned `lease-lost` (`complete` returned `already-terminal`). `JobQueue`
  then logged a spurious lease-lost warning and never emitted the job's real
  `failed`, `superseded` or `shutdown-released` event. A miss now returns the
  result the first write got, if the job holds a receipt for the same claim
  token and operation. A different token is still fenced out as `lease-lost`.
- Graceful shutdown no longer spends a retry. `release()` now gives the claim's
  attempt back, so `attempt` returns to its value before the claim. Before, each
  rolling deploy during a long job used up one attempt, and three deploys left a
  `maxAttempts: 3` job with one real try. `MongoJobQueue`, `DummyBackend` and
  `ImmediateBackend` all follow this rule.
- A claim never hands a handler a job with no attempts left. If a pending job
  already has `attempt >= maxAttempts` (a manual edit or a legacy document), the
  claim now fails it as `retries-exhausted` and moves to the next job. Before, a
  handler ran it beyond its budget. The failed job also frees its dedupe key.

### Added

- `cleanupOldJobs()` is now part of `IJobQueueBackend` (optional), and
  `DummyBackend` and `ImmediateBackend` implement it. It accepts a number
  (unchanged: completed, failed and superseded jobs older than that age) or a
  new `RetentionOptions` object, exported as a type. With the object form,
  `completedMaxAgeMs` ages completed jobs (default 7 days), and dead letters
  (`failed`, `superseded`) are kept unless you set `deadLetterMaxAgeMs`, so
  `listFailed` and `retry` can still reach them. `MongoJobQueue` now deletes in
  batches (`batchSize`, default 1000) instead of one large `deleteMany`.

## [0.5.1] - 2026-09-18

### Added

- `createVersionGate()` runs startup hooks only for the process carrying the
  newest version, so an older process booting beside a newer one cannot undo
  its work. A rolling deploy overlaps machines, and startup work that runs on
  every boot (index creation, `collMod` validators, migrations) otherwise
  reapplies on whichever process boots last. `runIfNewestVersion()` is the
  one-shot form.
- `buildTimestampFromFile()` returns the entrypoint's mtime as epoch
  milliseconds, for callers with no build identifier of their own. The gate
  itself reads no filesystem: `version` is required and accepts any ordered
  value, a `number` or a `Date`.

### Fixed

- `durabl/no-nondeterministic-control-path` now checks a `FunctionDeclaration`
  as well as an arrow function or function expression. A named, exported
  orchestrator whose 2nd param is typed `OrchestratorContext` was invisible, so
  the rule reported nothing on the only shape some consumers write — a clean
  lint run read as coverage that did not exist. Reported by Focuster as
  fo-wb7ec.

## [0.5.0] - 2026-09-12

A correctness release. No API is removed, but four fixes reject input or
output that 0.4 accepted silently. Read **Upgrading from 0.4** first.

### BREAKING

- `OrchestratorContext.step()` rejects a non-positive or non-finite `timeoutMs`
  override (`0`, negative, `Infinity`, `NaN`). The job fails terminally with
  the new exported `InvalidStepTimeout`. Before, the override silently disabled
  the step liveness cap.
- `durabl/no-nondeterministic-control-path` now reports `Promise.race` and
  `Promise.any` in orchestrator bodies. Their winner depends on timing, so a
  resumed run can take a different path.
- `failReason` is clipped to `maxLogMessageBytes` (default 4000 UTF-8 bytes)
  and ends with `… [truncated]` when clipped. Before, it was stored verbatim.
- Journal and log size caps count UTF-8 bytes, not UTF-16 code units. A step
  result with CJK or emoji text now reaches `JournalTooLarge` at its real size,
  up to 3x sooner than in 0.4.

### Upgrading from 0.4

1. Search orchestrator bodies for `timeoutMs`. Each value must be a positive
   finite number. To disable the cap, omit the option.
2. Run `eslint` with the `durabl` plugin. Replace any `Promise.race` or
   `Promise.any` in an orchestrator body with a step whose result is journaled.
3. If code matches `failReason` exactly, match on `failureKind` instead, or on
   a prefix.
4. If a step returns large non-ASCII payloads, check its size against the
   journal soft limit. Store large data outside the journal and return a
   reference.
5. Review idempotency keys on mutating steps that a *different* job can reach
   for the same entity, such as a retry after terminal failure. Use an
   entity-scoped key there, not the jobId default. See the updated
   restart-trial example in the README.

### Fixed

- `now()` / `uuid()` bootstrap state is durably appended before a helper-only
  run can complete or retry, preserving values across every resume path.
- `durabl/no-nondeterministic-control-path` rejects timing-dependent
  `Promise.race` and `Promise.any` in orchestrator bodies.
- A lease-lost report from the bootstrap flush no longer masks the orchestrator
  body's own error; the real failure is logged and reaches `fail()`.
- The reaper re-checks lease expiry at write time. A worker that heartbeats
  mid-sweep keeps its run instead of losing it to a second worker, and the
  recovered count reports only writes that applied.
- Journal and log size caps measure UTF-8 bytes, not UTF-16 code units, so
  CJK and emoji content can no longer exceed the caps on the wire. Clipping
  never splits a surrogate pair. `failReason` is clipped in all backends.
- If `startup()` fails to start push (e.g. change streams on a standalone
  mongod), processors return to the default poll interval instead of staying
  on the 60s safety net.

## [0.4.0] - 2026-08-25

### Added

- Structural failure classification. Terminal `failed` jobs carry a
  `failureKind`: `retries-exhausted`, `fatal` (poison payload), or `stalled`
  (reaper give-up). Distinguish poison from flaky structurally instead of
  substring-matching `failReason`.
- `JobQueue.listFailed(opts)` lists terminal failed jobs newest first, filterable
  by type, kind, and `since`. Served by a new partial index.
- `JobQueue.retry(jobId)` replays a terminal failed job: back to pending at
  attempt 0, failure markers cleared, replay logged. Returns `false` when the
  job is not terminal-failed or a live job holds its dedupe key.
- `QueueStats.failedByKind` breaks the failed count down by kind; legacy
  documents count under `'unknown'`.

### Changed

- `enqueue()` and `claimOrEnqueue()` throw `DedupeScopeConflictError` when a
  `dedupeKey` already has a live pending/active job under a *different*
  `dedupeScope`. Previously the mix got zero mutual exclusion between scopes,
  silently, because the unique indexes key on scope. Terminal history does not
  conflict.

### BREAKING

- Custom backends must now implement `listFailed()` and `retry()`.
- Code that intentionally mixes one `dedupeKey` across two scopes while a job is
  live will now throw at enqueue time instead of running without mutual
  exclusion.

## [0.3.1] - 2026-08-17

### Changed

- Retryable claim and reaper-sweep failures log at `warn`, not `error`. A
  failure that the backoff retries is not an error. A sustained outage still
  surfaces: after 5 consecutive failures the site logs `error` once. The count
  is per processor type for claims, and resets on the first success. The error
  object stays on the log line at both levels.

## [0.3.0] - 2026-08-14

Upgrade steps: [`docs/migrating.md`](docs/migrating.md).

### Added

- `JobQueue.runClaimed()` provides queue-managed execution for an existing claim.
  It completes successful handlers, records handler errors, drains same-key
  followers, and heartbeats the lease.
- `FatalJobError` records an immediate terminal failure without another retry.
- `superseded` terminal status, statistics, receipts, cleanup, and lifecycle events distinguish replaced work from failures.
- `coalesce: 'latest'` replaces the payload of the one pending follower.
  Omitting it preserves the first follower payload.
- `RunClaimedOptions.maxDrains` bounds additional same-key claims. The default is
  10 additional claims after the initial claim.
- `JobQueue.hasOutstanding()` reports advisory pending or active state for one
  type and dedupe key.
- `JobQueue.startReaper()` runs an immediate recovery sweep and returns its
  asynchronous result before it starts periodic sweeps.
- `GlobalQueueOptions`, `setGlobalBackend()`, `createJobQueue()`, and both
  `withGlobalQueue(backend, callback)` and
  `withGlobalQueue(backend, options, callback)` provide configured scopes.
- `release()` returns a live claim to the due pending queue. If a pending
  follower blocks release, it marks the old claim `superseded`.
- `QueueStats.oldestPendingLagMs`, `oldestPendingRunAt`, and `superseded`
  provide concrete backlog and retirement metrics.
- `JobQueue.installSignalHandlers()` drains in-flight jobs on SIGTERM and
  SIGINT. It never calls `process.exit()`.
- `JobQueueOptions.onJobEvent` emits lifecycle events for metrics. New events report reaper errors and shutdown releases.
- `ProcessorConfig.heartbeatIntervalMs` overrides the managed lease-renewal
  cadence without mutating the handler function.
- Property-based and fault-injection harnesses cover claim, dedupe, and lease
  invariants.

### Changed

- `JobQueue` now owns handler completion, failure, heartbeat, lease loss,
  same-key follower draining, and shutdown release.
- `JobContext` now contains only `signal` and `log(message)`.
- A successful handler return completes the job. An `Error` retries or fails at
  `maxAttempts`. If a pending follower covers a failed run, Durabl marks the old
  run `superseded`, drains the follower, then throws the original error.
- `FatalJobError` fails the job immediately and accepts `ErrorOptions`.
- `ImmediateBackend` now registers handlers through `queue.process()`.
  `enqueue()` waits for inline processing to finish.
- Direct terminal methods now return explicit result objects.
- `vitest` 2 moved to 4, and all npm advisories are clear. An `overrides` entry
  pins a patched `esbuild`.
- CI actions no longer use the deprecated Node 20 runtime.
- `ImmediateBackend` continues to ignore `delay` because it runs on enqueue.

### Fixed

- Per-claim terminal receipts survive later claims and reconcile the exact
  result of an ambiguous driver write, including `superseded`.
- Bounded shutdown fences new managed runs before its final snapshot. It aborts
  and releases claims that exceed the grace period. A queued follower
  supersedes the old claim.
- Managed heartbeat failures now have a local deadline. Durabl aborts the run
  and suppresses terminal writes when no renewal succeeds within one visibility
  timeout.
- `claimNext` skips a candidate blocked by `dedupeScope: 'pending'` instead of
  surfacing `E11000` and backing off the whole processor type.
- A retried or reaped active job no longer remains wedged behind its pending
  follower. The backend marks the old job `superseded`.
- `DummyBackend.claimNext` now enforces dedupe exclusivity and honors `runAt`.
- All backends now use the shared `assertStepMatches` divergence check.

### BREAKING

- Handlers must return for success, throw `Error` for retry, or throw
  `FatalJobError` for terminal failure. Manual `JobContext` lifecycle methods
  no longer exist.
- `ImmediateBackend.registerHandler` is removed. Register all handlers through
  `queue.process()`.
- `QueueStats.superseded`, `oldestPendingRunAt`, and `oldestPendingLagMs` are
  required fields for every backend.
- `startReaper()` now returns `Promise<StartReaperResult>`. Await the immediate
  recovery result.
- Custom backends must implement `claimNextByKey()`, `release()`, and
  `hasOutstanding()`.
- Custom backend `complete()`, `fail()`, `failFatal()`, and `release()` methods
  must return the new object result unions.

## [0.2.1] - 2026-08-07

### Added

- `durabl/testing` — a crash/resume harness for exercising orchestrator bodies
  without hand-rolling failure injection.

## [0.2.0] - 2026-08-06

### Added

- **Durable orchestration** (`Orchestrator`): DBOS-style step-level resume.
  Completed steps are journaled on the job document and skipped on resume, so a
  crash re-runs only the unfinished tail. Job-level retry alone re-runs a handler
  from the top, which for multi-step side-effect flows is a double-charge waiting
  to happen.
- `durabl/eslint` — opt-in plugin with `no-nondeterministic-control-path`, which
  catches the determinism violations the resume model depends on.
- Journal capability as an optional backend contract, with claim-token fenced
  lifecycle writes so a zombie worker cannot mutate a reclaimed job.

### Changed

- Step machine narrowed onto a `StepJournalPort` interface.

### Fixed

- Dedupe, lease, shutdown, log and reaper hardening. Notably: `logs[]` is bounded
  structurally so a chatty handler cannot grow a document to the 16MB cap and
  thereby break the *terminal* write that records why the job failed.
- Concurrency slot is reserved before the claim `await`, so a burst of push
  notifications cannot overshoot the per-instance cap.
- Jittered retry backoff, so a fast-failing handler cannot burn every attempt in
  milliseconds and a downstream outage does not become an instant-retry storm.

## [0.1.1] - 2026-06-12

### Changed

- Ship CJS-first so CommonJS bundlers (Meteor) consume the package cleanly.
- Align `package.json` with the published dual-package layout.

## [0.1.0] - 2026-06-10

### Added

- Initial release. Mongo-backed durable job queue: atomic claim via
  `findOneAndUpdate`, retries, visibility-timeout leases, dedupe keys with
  `pending` / `pending+active` scopes, and change-stream push with a poll-loop
  safety net.

[unreleased]: https://github.com/hexsprite/durabl/compare/v0.6.2...HEAD
[0.6.2]: https://github.com/hexsprite/durabl/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/hexsprite/durabl/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/hexsprite/durabl/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/hexsprite/durabl/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/hexsprite/durabl/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/hexsprite/durabl/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/hexsprite/durabl/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/hexsprite/durabl/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/hexsprite/durabl/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/hexsprite/durabl/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/hexsprite/durabl/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/hexsprite/durabl/releases/tag/v0.1.0
