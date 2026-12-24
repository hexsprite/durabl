/**
 * IJobQueueBackend Interface
 *
 * Defines the contract for job queue implementations.
 * Implementations: MongoJobQueue (prod), DummyBackend (unit tests),
 * ImmediateBackend (integration tests)
 */

import type {
  AppendStepResult,
  CompleteClaimedResult,
  CompleteJobResult,
  EnqueueOptions,
  FailFatalJobResult,
  FailJobResult,
  HeartbeatClaimedResult,
  Job,
  JobHandle,
  LifecycleWriteResult,
  ListFailedOptions,
  QueueStats,
  ReleaseJobResult,
  RetentionOptions,
  StepRecord,
} from '../types'

/** @internal Queue-to-inline-backend processor registration capability. */
export const registerInlineProcessor = Symbol('durabl.registerInlineProcessor')

/**
 * @internal Local epoch ms at which the claim request was sent, stamped on a
 * claimed job by a backend whose `claimedAt` is not this process's clock
 * (`MongoJobQueue` uses the server clock). `JobQueue` starts its local lease
 * deadline from it, because comparing a server `claimedAt` with `Date.now()`
 * carries the host's clock skew. Without it, `JobQueue` falls back to
 * `claimedAt`, which is correct for single-process backends.
 */
export const localClaimedAt = Symbol('durabl.localClaimedAt')

/** @internal A claimed job that may carry a {@link localClaimedAt} stamp. */
export type LocalClaimStamp = { [localClaimedAt]?: number }

/** @internal Managed callback installed by {@link JobQueue.process}. */
export type InlineProcessor = (job: JobHandle<unknown>) => Promise<void>

export interface IJobQueueBackend {
  /**
   * True for backends that execute enqueued jobs inline through the internal
   * {@link registerInlineProcessor} capability instead of the poll loop.
   * {@link JobQueue} reads this flag to refuse durable orchestration, whose
   * wrapper requires the normal claim processor.
   */
  readonly executesInline?: boolean

  /** @internal Register the queue-owned managed callback for an inline backend. */
  [registerInlineProcessor]?(type: string, processor: InlineProcessor): void

  /**
   * Add a job to the queue.
   * @returns Job ID if created, null if dedupe prevented creation
   */
  enqueue(
    type: string,
    data: unknown,
    options?: EnqueueOptions,
  ): Promise<string | null>

  /**
   * Atomically create and claim a job for immediate inline execution.
   * With latest coalescing, keep the active payload immutable and atomically
   * create or replace one pending follower's data.
   * @returns JobHandle if claimed, null if another job holds the dedupe slot
   */
  claimOrEnqueue<T>(
    type: string,
    data: T,
    options?: EnqueueOptions,
  ): Promise<JobHandle<T> | null>

  /**
   * Claim the next available job for processing.
   * Used by the poll-based processor loop.
   * @returns Job if one was claimed, null if none available
   */
  claimNext<T>(type: string): Promise<Job<T> | null>

  /**
   * Atomically claim the next due pending job for one type and dedupe key.
   * Used to drain one coalesced follower after its active predecessor commits.
   */
  claimNextByKey<T>(
    type: string,
    dedupeKey: string,
  ): Promise<JobHandle<T> | null>

  /**
   * Mark job as successfully completed.
   *
   * When `claimToken` is provided the write is lease-fenced: it only applies
   * if the job is still `active` under that token. A miss returns a
   * `lease-lost` result and modifies nothing. A zombie worker can never clobber
   * a job reclaimed by another worker.
   */
  complete(jobId: string, claimToken?: string): Promise<CompleteJobResult>

  /**
   * Mark job as failed. Will retry if attempts remain.
   *
   * When `claimToken` is provided the write is lease-fenced (see
   * {@link complete}); a miss returns a `lease-lost` result and modifies nothing.
   */
  fail(
    jobId: string,
    reason: string,
    claimToken?: string,
  ): Promise<FailJobResult>

  /**
   * Mark job as permanently failed. No retry.
   *
   * When `claimToken` is provided the write is lease-fenced (see
   * {@link complete}); a miss returns a `lease-lost` result and modifies nothing.
   */
  failFatal(
    jobId: string,
    reason: string,
    claimToken?: string,
  ): Promise<FailFatalJobResult>


  /**
   * Return a live claim to the due pending queue without recording a failure.
   * A supplied claim token fences the write against replacement owners.
   *
   * A release gives the claim's attempt back: `attempt` returns to the value it
   * had before the claim, and never drops below 0. The handler did not fail, so
   * a deploy must not spend a retry. A `superseded` release is terminal and
   * changes no attempt.
   */
  release(jobId: string, claimToken?: string): Promise<ReleaseJobResult>

  /**
   * Add a log entry to the job.
   */
  log(jobId: string, message: string): Promise<void>

  /**
   * Extend a job's lease so the reaper's visibility timeout does not reclaim
   * it.
   *
   * When `claimToken` is provided the write is lease-fenced exactly like
   * {@link complete}: it only applies while the job is still `active` under
   * that token, and a miss returns `'lease-lost'` having modified nothing.
   * Without the fence a zombie worker keeps renewing a lease it no longer
   * holds — extending the *current* owner's window on its behalf and stamping
   * `claimedAt` onto jobs in states where it is meaningless.
   */
  heartbeat(
    jobId: string,
    claimToken?: string,
  ): Promise<LifecycleWriteResult>

  /** Return whether this type and dedupe key has a pending or active job. */
  hasOutstanding(type: string, dedupeKey: string): Promise<boolean>

  /**
   * List terminal `failed` jobs, newest failure first. This is the dead-letter
   * view: filter by {@link ListFailedOptions.failureKind} to separate poison
   * (`fatal`) from flaky (`retries-exhausted`) and stalled without
   * substring-matching `failReason`.
   */
  listFailed(opts?: ListFailedOptions): Promise<Job[]>

  /**
   * Replay a terminal `failed` job: back to `pending` with `attempt` reset,
   * failure markers cleared, and a log line recording the manual replay.
   *
   * Returns `false` when the job is not terminal-failed, the key's pending slot
   * is occupied, or a live job holds the key under a different scope.
   */
  retry(jobId: string): Promise<boolean>

  /**
   * Delete old terminal jobs. Returns the number deleted. Optional: callers
   * check `typeof backend.cleanupOldJobs === 'function'` first.
   *
   * - No argument: `completed`, `failed` and `superseded` jobs older than
   *   7 days.
   * - A number: the same, with that age (ms) for all three.
   * - A {@link RetentionOptions} object: `completed` jobs use
   *   `completedMaxAgeMs` (default 7 days). Dead letters (`failed`,
   *   `superseded`) use `deadLetterMaxAgeMs`. If that is omitted or `null`,
   *   dead letters are kept.
   *
   * Pending and active jobs are never deleted. A non-finite or negative age
   * throws before anything is deleted.
   */
  cleanupOldJobs?(retention?: number | RetentionOptions): Promise<number>

  /**
   * Find a job by query. Use for utilities like expiring stale jobs.
   * @returns Job if found, null otherwise
   */
  findOne<T>(query: Record<string, unknown>): Promise<Job<T> | null>

  /**
   * Get queue statistics.
   * @param type Optional job type filter
   */
  getStats(type?: string): Promise<QueueStats>

  /**
   * Initialize backend (create indexes, etc).
   */
  startup(): Promise<void>

  /**
   * Graceful shutdown. Wait for active jobs to complete.
   *
   * `JobQueue.shutdown()` calls this after its own drain and waits at most one
   * second for it, so release resources here and do not start long work.
   * @param timeoutMs Maximum time to wait
   */
  shutdown(timeoutMs?: number): Promise<void>

  /**
   * Clear all jobs from the queue. Used for testing.
   */
  resetStorage(): Promise<void>

  /**
   * Reaper sweep: route `active` jobs whose lease expired (claimed longer ago
   * than `visibilityTimeoutMs`) back to `pending`, or to terminal `failed`
   * when attempts are exhausted. Optional — test backends may omit it.
   *
   * Prefer driving this via {@link JobQueue.startReaper}, which passes the
   * queue's configured `visibilityTimeoutMs` — the single source of truth the
   * Orchestrator also sizes heartbeats from. Passing a custom value directly
   * is for tests/manual ops only; a value that disagrees with the queue's
   * breaks the heartbeat/lease contract (§7.1).
   *
   * Implementations should bound the work of a single sweep (`maxPerSweep`)
   * and let the remainder drain across later ticks — after a mass worker death
   * an unbounded pass walks the entire stuck set while the system is already
   * degraded. A return value equal to the bound means there is more waiting.
   *
   * @returns Number of stuck jobs handled (re-queued + failed).
   */
  recoverStuckJobs?(
    visibilityTimeoutMs?: number,
    maxPerSweep?: number,
  ): Promise<number>

  /**
   * Subscribe to a push-style notification when a new pending job becomes
   * available. Backends that support real-time notifications (e.g. MongoDB
   * change streams) invoke the listener with the job type shortly after the
   * job document is inserted.
   *
   * The listener may also be invoked with an **empty string** `''` as a
   * catch-up sentinel — for example, each time a MongoDB change stream
   * opens, on startup and on a reconnect, to nudge processors to re-poll for
   * any jobs that landed before the stream could report them. Callers should treat an empty-string type as "try any
   * registered processor" rather than looking up a specific queue.
   *
   * ## Return value semantics
   *
   * There are three distinct states, and callers must distinguish them:
   *
   * 1. **Method omitted entirely** — backend has no concept of push (e.g.
   *    `DummyBackend`). Callers detect this via `backend.onJobAvailable?.`
   *    and fall back to polling with the default interval.
   *
   * 2. **Method present, returns `null`** — backend *could* support push
   *    but it is currently disabled (e.g. `MongoJobQueue` with the
   *    `useChangeStreams` flag off). Callers should fall back to polling,
   *    exactly as if the method were omitted. This case exists so the
   *    backend type can stay stable across runtime configuration changes.
   *
   * 3. **Method present, returns an unsubscribe function** — push is
   *    active. Callers may bump their poll interval to a safety-net value
   *    and rely on the listener for low-latency pickup.
   *
   * Backends without push support may omit this method entirely; callers
   * MUST tolerate its absence and MUST also tolerate a `null` return.
   *
   * @returns An unsubscribe function, or `null` if push is not active.
   */
  onJobAvailable?(listener: (type: string) => void): (() => void) | null

  // ---------------------------------------------------------------------------
  // Durable-orchestration journal capability (optional). Detect-by-presence,
  // mirroring `onJobAvailable?`. A backend either implements all four or none;
  // `JobQueue` asserts the capability before an `Orchestrator` uses it.
  // §3.5/§3.6.
  // ---------------------------------------------------------------------------

  /** Read the step journal for a job, normalized to ascending `seq`. */
  readSteps?(jobId: string): Promise<StepRecord[]>

  /**
   * Lease-fenced, idempotent conditional append of one step record. Also bumps
   * `claimedAt` (a free lease extension between steps, §7.4). An
   * `already-recorded` result carries the existing record so callers need no
   * follow-up journal read. §3.6.
   */
  appendStep?(
    jobId: string,
    claimToken: string,
    record: StepRecord,
  ): Promise<AppendStepResult>

  /**
   * Lease-fenced final completion (claim-token-only). §3.6.
   *
   * Matches `active` OR `failed` under the same token: the reaper may mark an
   * attempt-exhausted job `failed` without clearing its token, and if that
   * worker then finishes every step the completed work must not be lost —
   * the run flips to `completed` (clearing `failReason`). A genuinely
   * reclaimed job carries a DIFFERENT token, so it still returns
   * `'lease-lost'`.
   */
  completeClaimed?(
    jobId: string,
    claimToken: string,
  ): Promise<CompleteClaimedResult>

  /** Lease-fenced heartbeat (claim-token-only). §7. */
  heartbeatClaimed?(
    jobId: string,
    claimToken: string,
  ): Promise<HeartbeatClaimedResult>
}
