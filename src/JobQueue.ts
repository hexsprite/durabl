/** JobQueue - main API wrapping a backend with processor loop management. */
import { defaultLogger, type Logger } from './logger'

import {
  localClaimedAt,
  registerInlineProcessor,
  type IJobQueueBackend,
  type LocalClaimStamp,
} from './backends/IJobQueueBackend'
import {
  LeaseHandoff,
  LeaseLostError,
  OrchestrationUnsupportedError,
} from './journal/errors'
import { assertValidLatestCoalescing, FatalJobError } from './types'
import type {
  AppendStepResult,
  CompleteClaimedResult,
  EnqueueOptions,
  HeartbeatClaimedResult,
  Job,
  JobContext,
  JobHandle,
  JobEvent,
  JobEventSink,
  JobHandler,
  ListFailedOptions,
  ProcessorConfig,
  QueueStats,
  StepRecord,
  RunClaimedOptions,
  StartReaperResult,
} from './types'

type InlineSlotWaiter = (acquired: boolean) => void

/** A parked poll loop, tracked so a wake-up or a shutdown can cut it short. */
interface PendingSleep {
  timer: ReturnType<typeof setTimeout>
  /** When the sleep ends by itself, epoch ms. */
  dueAt: number
  /** `true`: claim now. `false`: only work out a new wait. */
  resolve: (claimNow: boolean) => void
}

interface ReaperLoop {
  starting: Promise<StartReaperResult> | null
}

interface ProcessorState {
  type: string
  handler: JobHandler<unknown>
  config: Required<ProcessorConfig>
  running: boolean
  /** Slots in use, by a running job or by a claim in flight. */
  activeCount: number
  /** The part of `activeCount` that is claims in flight. */
  claiming: number
  /**
   * A wake is still unanswered: it found every slot in use while a claim was
   * in flight, or its own claim threw. A claim already in flight may have read
   * the queue before the job existed, so its answer does not count: claim
   * again. A claim that starts later takes the wake over and clears this.
   */
  rescan: boolean
  /** The poll loop's current sleep, or null while the loop is claiming. */
  sleep: PendingSleep | null
  inlineSlotWaiters: InlineSlotWaiter[]
  /** Current backoff delay after errors (resets when the backend answers). */
  backoffMs: number
  /** Consecutive claim failures (resets on any successful claim call). */
  claimFailures: number
  /** True when the consumer passed `pollInterval`; the queue never overrides it. */
  pollIntervalExplicit: boolean
}

interface ManagedRun {
  handle: JobHandle<unknown>
  controller: AbortController
  stopHeartbeat: () => void
  settled: Promise<void>
  resolveSettled: () => void
  /**
   * Local lease deadline (epoch ms on this process's clock): local claim time
   * or last confirmed renewal + visibility timeout. Never mixed with backend
   * timestamps, which may come from another clock.
   */
  leaseDeadlineAt: number
  /** True while a terminal write is in flight; the heartbeat stays out of its way. */
  writing: boolean
}

type ManagedExecutionResult =
  | { status: 'completed' }
  | { status: 'superseded'; handlerError: unknown }
  | { status: 'stopped' }

/**
 * Consecutive retryable failures before a warn escalates to one error.
 *
 * A failure that the backoff will retry is not an error — logging it as one
 * turns a short Mongo outage into an inbox issue per processor type. A
 * sustained outage still surfaces: at this count the site logs error once.
 */
const ESCALATE_AFTER_FAILURES = 5

const MIN_BACKOFF_MS = 1000
const MAX_BACKOFF_MS = 60000
const DEFAULT_POLL_INTERVAL_MS = 5000
/** Safety-net poll interval when backend pushes new-job notifications. */
const PUSH_POLL_INTERVAL_MS = 60000
/** Default reaper visibility timeout. */
const DEFAULT_VISIBILITY_TIMEOUT_MS = 300000
/** Longest delay setTimeout can hold; Node turns a longer one into 1ms. */
const MAX_TIMER_MS = 2 ** 31 - 1
/** Default cadence for the built-in reaper timer ({@link JobQueue.startReaper}). */
const DEFAULT_REAPER_INTERVAL_MS = 60000
const DEFAULT_MAX_DRAINS = 10
/** Maximum wait in shutdown for release writes, then for the backend to close. */
const SHUTDOWN_RELEASE_WAIT_MS = 1000
/**
 * Retry policy for a managed lifecycle write that throws: tries in total, the
 * first delay, and the delay cap. Delays double: 200, 400, 800, 1600, 3200ms.
 */
const WRITE_RETRY_MAX_TRIES = 6
const WRITE_RETRY_BASE_MS = 200
const WRITE_RETRY_MAX_MS = 5000

/**
 * When this process claimed `job`, on this process's clock.
 *
 * A server-clock backend stamps {@link localClaimedAt}; its `claimedAt` is
 * server time, and comparing that with `Date.now()` would move the lease
 * deadline by the host's clock skew. Single-process backends stamp
 * `claimedAt` with this process's clock, so it is safe as the fallback.
 */
function localClaimTime(job: Job<unknown>): number {
  return (
    (job as Job<unknown> & LocalClaimStamp)[localClaimedAt] ??
    job.claimedAt?.getTime() ??
    Date.now()
  )
}
/**
 * Recovered-count at which a sweep is assumed to have hit the backend's batch
 * cap. Mirrors `DEFAULT_REAPER_BATCH_SIZE` in MongoJobQueue; a full batch means
 * there is more waiting, which is the signal worth alerting on.
 */
const REAPER_SATURATION_HINT = 1000

/** Options for the {@link JobQueue} constructor. */
export interface JobQueueOptions {
  /**
   * The reaper visibility timeout (ms) this queue is operated with. Single
   * source of truth (§7.1): the {@link Orchestrator} reads it to size the
   * heartbeat, and {@link JobQueue.startReaper} passes it to the backend's
   * `recoverStuckJobs()` — configure it here, nowhere else.
   * Must be a positive number, at most 2147483647 (about 24.8 days), which is
   * the longest delay a Node timer can hold. Default: 300000.
   */
  visibilityTimeoutMs?: number
  /**
   * Metrics sink for lifecycle events. Absent means zero behaviour change and
   * zero cost beyond one undefined check.
   *
   * Logs are for a human reading an incident; this is for a machine counting.
   * Called synchronously and fire-and-forget: a throwing sink is caught and
   * reported through the logger, never allowed to fail a job or take down a
   * worker — same reasoning as the fire-and-forget `ctx.log` write. An async
   * sink that rejects is reported the same way; the queue does not wait for it.
   */
  onJobEvent?: JobEventSink
}

/** Options captured with the global backend. */
export type GlobalQueueOptions = JobQueueOptions & { logger?: Logger }

export class JobQueue {
  private backend: IJobQueueBackend
  private log: Logger
  private processors: Map<string, ProcessorState> = new Map()
  private isShuttingDown = false
  private unsubscribePush: (() => void) | null = null
  private reaperTimer: ReturnType<typeof setTimeout> | null = null

  /** Consecutive reaper sweep failures (resets on the first success). */
  private reaperFailures = 0
  /** Identity fences continuations from a stopped loop, even after a restart. */
  private reaper: ReaperLoop | null = null
  /** A stopped loop can still own a backend call until that call settles. */
  private reaperSweep: Promise<number | null> | null = null
  /** In-flight drain started by {@link installSignalHandlers}, if any. */
  private signalDrain: Promise<void> | null = null
  /** The last signal that arrived during the drain; sent again after it. */
  private deferredSignal: NodeJS.Signals | null = null
  /** Claims currently owned by queue-managed handler execution. */
  private managedRuns: Set<ManagedRun> = new Set()
  /** Backend claims whose reply has not been handled yet. */
  private claimsInFlight: Set<Promise<void>> = new Set()
  /** Shutdown releases that have not settled yet. */
  private releasesInFlight: Set<Promise<void>> = new Set()
  /** Metrics sink, if configured. */
  private onJobEvent?: JobEventSink
  /** Reaper visibility timeout this queue is operated with (§7.1). */
  readonly visibilityTimeoutMs: number

  constructor(
    backend: IJobQueueBackend,
    logger: Logger = defaultLogger,
    options: JobQueueOptions = {},
  ) {
    this.backend = backend
    this.log = logger.child({ category: 'JobQueue' })
    this.onJobEvent = options.onJobEvent
    this.visibilityTimeoutMs =
      options.visibilityTimeoutMs ?? DEFAULT_VISIBILITY_TIMEOUT_MS
    // A zero/negative window would make the reaper reclaim every active job
    // instantly and the Orchestrator size its heartbeat to setTimeout(0).
    if (
      !Number.isFinite(this.visibilityTimeoutMs) ||
      this.visibilityTimeoutMs <= 0
    ) {
      throw new Error(
        `visibilityTimeoutMs must be a positive finite number of milliseconds, got ${this.visibilityTimeoutMs}`,
      )
    }
    // The lease deadline is a timer. An overflow would abort every run at once.
    if (this.visibilityTimeoutMs > MAX_TIMER_MS) {
      throw new Error(
        `visibilityTimeoutMs must be at most ${MAX_TIMER_MS} milliseconds (about 24.8 days), got ${this.visibilityTimeoutMs}`,
      )
    }
    // A backend may implement onJobAvailable but return null when push is
    // currently disabled (MongoJobQueue w/ change streams flag off). Only
    // treat it as push-capable when we get a live unsubscribe back.
    const unsub = backend.onJobAvailable?.((t) => this.tryProcessNext(t))
    if (unsub) this.unsubscribePush = unsub
  }

  /** Add a job. Returns job ID, or null if dedupe prevented creation. */
  async enqueue(
    type: string,
    data: unknown,
    options?: EnqueueOptions,
  ): Promise<string | null> {
    const jobId = await this.backend.enqueue(type, data, options)
    // Inline backends already awaited their registered managed callback.
    if (jobId && !this.backend.executesInline) this.tryProcessNext(type)
    return jobId
  }

  /** Atomically create+claim for inline execution (coalescing pattern). */
  async claimOrEnqueue<T>(
    type: string,
    data: T,
    options?: EnqueueOptions,
  ): Promise<JobHandle<T> | null> {
    assertValidLatestCoalescing(options)
    this.assertRunAdmission()
    const claimHandled = this.holdForClaim()
    try {
      const handle = await this.backend.claimOrEnqueue(type, data, options)
      if (handle && !this.runAdmissionOpen()) {
        await this.rejectClaimAfterShutdown(handle)
      }
      return handle
    } finally {
      claimHandled()
    }
  }

  /**
   * Execute a live claim under queue-owned lifecycle management.
   *
   * A successful return or superseded failure can claim one pending follower
   * with the same key. The chain preserves and later throws the first
   * superseded handler error after newer work runs.
   */
  async runClaimed<T>(
    initial: JobHandle<T>,
    handler: JobHandler<T>,
    options: RunClaimedOptions = {},
  ): Promise<void> {
    if (!this.runAdmissionOpen()) {
      await this.rejectClaimAfterShutdown(initial)
    }
    const maxDrains = options.maxDrains ?? DEFAULT_MAX_DRAINS
    this.assertValidMaxDrains(maxDrains)
    await this.executeManagedChain(initial, handler, maxDrains)
  }

  /**
   * Register a managed processor. Inline backends invoke it during enqueue;
   * other backends start a polling loop.
   */
  process<T>(
    type: string,
    handler: JobHandler<T>,
    config: ProcessorConfig = {},
  ): void {
    if (this.processors.has(type)) {
      throw new Error(`Processor already registered for type: ${type}`)
    }

    const defaultPollInterval = this.unsubscribePush
      ? PUSH_POLL_INTERVAL_MS
      : DEFAULT_POLL_INTERVAL_MS

    const state: ProcessorState = {
      type,
      handler: handler as JobHandler<unknown>,
      config: {
        concurrency: config.concurrency ?? 1,
        pollInterval: config.pollInterval ?? defaultPollInterval,
        heartbeatIntervalMs:
          config.heartbeatIntervalMs ??
          Math.max(1, Math.floor(this.visibilityTimeoutMs / 3)),
      },
      running: true,
      activeCount: 0,
      claiming: 0,
      rescan: false,
      sleep: null,
      backoffMs: 0,
      claimFailures: 0,
      inlineSlotWaiters: [],
      pollIntervalExplicit: config.pollInterval !== undefined,
    }

    const register = this.backend[registerInlineProcessor]
    if (this.backend.executesInline && !register) {
      throw new Error('inline backend does not expose managed processor registration')
    }

    this.processors.set(type, state)
    if (register) {
      register.call(this.backend, type, async (job) => {
        const acquired = await this.acquireInlineSlot(state)
        if (!acquired) {
          await this.releaseForShutdown(job)
          return
        }
        try {
          await this.executeManagedChain(
            job,
            state.handler,
            DEFAULT_MAX_DRAINS,
            state.config.heartbeatIntervalMs,
          )
        } finally {
          this.releaseInlineSlot(state)
        }
      })
      return
    }
    void this.startProcessorLoop(state)
  }

  /**
   * Try to process next job if processor has capacity. Called after
   * enqueue, after job completion, and on push notifications.
   *
   * Empty-string `type` is a catch-up sentinel used by push backends (e.g.
   * `MongoChangeStreamWatcher` when it opens a stream): "any processor may
   * have missed any number of jobs — fill them all". Without it, reconnect
   * pickup latency would fall back to the safety-net poll.
   */
  private tryProcessNext(type: string): void {
    if (this.isShuttingDown) return
    if (type === '') {
      for (const state of this.processors.values()) {
        void this.fillSlots(state)
      }
      return
    }
    const state = this.processors.get(type)
    if (!state || !state.running) return
    void this.claimAndProcess(state)
  }

  /**
   * Claim until every slot is in use or the queue is empty. claimAndProcess
   * returns false in both cases, and also when a claim throws.
   */
  private async fillSlots(state: ProcessorState, isPoll = false): Promise<void> {
    while (state.running && !this.isShuttingDown) {
      if (!(await this.claimAndProcess(state, isPoll))) return
    }
  }

  /**
   * Claim next job and process it if available.
   * Wraps backend calls in try/catch to prevent processor death on transient errors.
   *
   * The concurrency slot is reserved *synchronously* (incrementing
   * `activeCount` before the `await backend.claimNext`) and rolled back if no
   * job is claimed. Reserving before yielding is load-bearing: `claimNext`
   * yields, so two concurrent callers (e.g. a burst of push notifications)
   * would otherwise both pass a check-then-await gate and both claim distinct
   * jobs, overshooting the cap on this instance. The atomic per-job claim only
   * stops two workers taking the *same* job — it can't bound one instance's
   * own concurrency.
   *
   * A wake that finds every slot in use is remembered in `rescan` while a claim
   * is in flight. When the slots all hold running jobs there is nothing to
   * remember: each job claims again as it finishes.
   *
   * @param isPoll the poll loop made this claim. Only its failures lengthen the
   *   backoff, so a burst of failed wakes counts as one failure.
   * @returns `true` if a job was claimed and handed to `processJob`.
   */
  private async claimAndProcess(
    state: ProcessorState,
    isPoll = false,
  ): Promise<boolean> {
    if (state.activeCount >= state.config.concurrency) {
      state.rescan = state.claiming > 0
      return false
    }

    // Reserve the slot now, before any await, so concurrent callers see it.
    state.activeCount++
    state.claiming++
    const takesOverWake = state.rescan
    state.rescan = false
    const claimHandled = this.holdForClaim()
    let job: Job | null
    try {
      job = await this.backend.claimNext(state.type)
      // Hand over before claimHandled(): shutdown must always see either the
      // claim or the run. processJob's finally releases the slot.
      if (job) void this.processJob(state, job)
      else state.activeCount--
    } catch (err) {
      state.activeCount--
      this.backOffAfterClaimError(state, err, isPoll)
      return false
    } finally {
      state.claiming--
      claimHandled()
    }

    // The backend answered, with or without a job, so the outage is over.
    state.claimFailures = 0
    if (state.backoffMs > 0) {
      state.backoffMs = 0
      this.pollWithin(state, state.config.pollInterval)
    }
    // Several wakes may share the one flag, so a job found for it can have
    // others behind it.
    if (state.rescan || (takesOverWake && job)) void this.fillSlots(state)
    // Not `!== null`: an untyped backend may resolve undefined, and fillSlots
    // would loop on it forever.
    return Boolean(job)
  }

  /**
   * Log a failed claim and arm its retry. The retry makes a single failure a
   * warn; only a sustained streak escalates to error.
   */
  private backOffAfterClaimError(
    state: ProcessorState,
    err: unknown,
    isPoll: boolean,
  ): void {
    state.claimFailures++
    const level =
      state.claimFailures === ESCALATE_AFTER_FAILURES ? 'error' : 'warn'
    this.log[level](
      { err, type: state.type, failures: state.claimFailures },
      'error claiming next job',
    )
    if (state.backoffMs === 0) state.backoffMs = MIN_BACKOFF_MS
    else if (isPoll) {
      state.backoffMs = Math.min(MAX_BACKOFF_MS, state.backoffMs * 2)
    }
    state.rescan = true
    this.pollWithin(state, state.backoffMs)
  }

  /** Get queue statistics. */
  async getStats(type?: string): Promise<QueueStats> {
    return this.backend.getStats(type)
  }

  /**
   * List terminal `failed` jobs, newest first — the dead-letter view. Filter
   * by `failureKind` to tell poison (`fatal`) from flaky (`retries-exhausted`)
   * and stalled structurally, without matching on message text.
   */
  async listFailed(opts: ListFailedOptions = {}): Promise<Job[]> {
    return this.backend.listFailed(opts)
  }

  /**
   * Replay a terminal `failed` job: back to `pending`, attempt reset to 0,
   * failure markers cleared. Returns `false` if the job isn't terminal-failed
   * or a live job under the same dedupe key would collide.
   */
  async retry(jobId: string): Promise<boolean> {
    return this.backend.retry(jobId)
  }

  /** Return whether this type and dedupe key has a pending or active job. */
  async hasOutstanding(type: string, dedupeKey: string): Promise<boolean> {
    return this.backend.hasOutstanding(type, dedupeKey)
  }

  // --- Durable-orchestration journal passthroughs (§3.5) --------------------
  // Thin delegations so an Orchestrator depends only on JobQueue and never
  // reaches around it to the backend. Each throws OrchestrationUnsupportedError
  // if the backend lacks the capability.

  /** Throw if the backend cannot host durable orchestrations. */
  assertJournalCapable(): void {
    // Inline execution has no durable handoff after enqueue returns, so it
    // cannot model orchestration crash recovery even though process callbacks
    // now share the managed lifecycle path.
    if (this.backend.executesInline) {
      throw new OrchestrationUnsupportedError(
        'executesInline',
        'backend executes jobs inline during enqueue, so it cannot host durable ' +
          'orchestrations — use DummyBackend for orchestration unit tests',
      )
    }
    if (typeof this.backend.readSteps !== 'function') {
      throw new OrchestrationUnsupportedError('readSteps')
    }
    if (typeof this.backend.appendStep !== 'function') {
      throw new OrchestrationUnsupportedError('appendStep')
    }
    if (typeof this.backend.completeClaimed !== 'function') {
      throw new OrchestrationUnsupportedError('completeClaimed')
    }
    if (typeof this.backend.heartbeatClaimed !== 'function') {
      throw new OrchestrationUnsupportedError('heartbeatClaimed')
    }
  }

  async readSteps(jobId: string): Promise<StepRecord[]> {
    if (!this.backend.readSteps) {
      throw new OrchestrationUnsupportedError('readSteps')
    }
    return this.backend.readSteps(jobId)
  }

  async appendStep(
    jobId: string,
    claimToken: string,
    record: StepRecord,
  ): Promise<AppendStepResult> {
    if (!this.backend.appendStep) {
      throw new OrchestrationUnsupportedError('appendStep')
    }
    return this.backend.appendStep(jobId, claimToken, record)
  }

  async completeClaimed(
    jobId: string,
    claimToken: string,
  ): Promise<CompleteClaimedResult> {
    if (!this.backend.completeClaimed) {
      throw new OrchestrationUnsupportedError('completeClaimed')
    }
    return this.backend.completeClaimed(jobId, claimToken)
  }

  async heartbeatClaimed(
    jobId: string,
    claimToken: string,
  ): Promise<HeartbeatClaimedResult> {
    if (!this.backend.heartbeatClaimed) {
      throw new OrchestrationUnsupportedError('heartbeatClaimed')
    }
    return this.backend.heartbeatClaimed(jobId, claimToken)
  }

  /** Initialize the queue (create indexes, etc). */
  async startup(): Promise<void> {
    try {
      await this.backend.startup()
    } catch (err) {
      // The backend advertised push but could not bring it up (e.g. change
      // streams on a standalone mongod). Degrade to the poll default before
      // surfacing the error so a consumer that catches and continues is not
      // silently left on the 60s safety net.
      this.dropPush()
      throw err
    }
  }

  /**
   * Push was subscribed in the constructor on the promise that startup() would
   * open the stream. If it never did, every processor is parked on the 60s
   * safety-net interval with nothing to wake it. Unsubscribe, and return every
   * processor that inherited the push default to the poll default. Explicit
   * intervals are the consumer's and are left alone.
   */
  private dropPush(): void {
    if (!this.unsubscribePush) return
    this.unsubscribePush()
    this.unsubscribePush = null
    for (const state of this.processors.values()) {
      if (!state.pollIntervalExplicit) {
        state.config.pollInterval = DEFAULT_POLL_INTERVAL_MS
      }
    }
    // Loops already asleep for up to 60s: wake them so the new interval
    // takes effect now, not after the old sleep expires. Each loop re-reads
    // its config on the next iteration.
    this.wakePollLoops()
  }

  /**
   * Start the stuck-job reaper with one immediate recovery, then periodic
   * non-overlapping sweeps.
   *
   * The queue's `visibilityTimeoutMs` is the single lease-window source of
   * truth. A startup sweep failure is reported but does not disable later
   * sweeps. The timer is unref'd and cleared by {@link stopReaper} or
   * {@link shutdown}.
   *
   * @param intervalMs sweep cadence after the immediate recovery. Default: 60000.
   */
  startReaper(
    intervalMs = DEFAULT_REAPER_INTERVAL_MS,
  ): Promise<StartReaperResult> {
    if (!Number.isFinite(intervalMs) || intervalMs <= 0) {
      return Promise.reject(
        new Error(
          `startReaper intervalMs must be a positive finite number of milliseconds, got ${intervalMs}`,
        ),
      )
    }
    if (typeof this.backend.recoverStuckJobs !== 'function') {
      return Promise.reject(
        new Error('startReaper: backend does not implement recoverStuckJobs'),
      )
    }
    if (this.reaper) {
      return this.reaper.starting ?? Promise.resolve({ status: 'already-running' })
    }

    const loop: ReaperLoop = { starting: null }
    this.reaper = loop
    const current = () => this.reaper === loop && !this.isShuttingDown
    const sweep = async (phase: 'startup' | 'periodic'): Promise<number | null> => {
      if (this.reaperSweep) await this.reaperSweep
      if (!current()) return null
      const running = this.runReaperSweep(phase)
      this.reaperSweep = running
      try {
        return await running
      } finally {
        this.reaperSweep = null
      }
    }

    const tick = async (): Promise<void> => {
      await sweep('periodic')
      if (current()) this.armReaper(tick, intervalMs)
    }

    loop.starting = sweep('startup').then((recovered) => {
      loop.starting = null
      if (current()) this.armReaper(tick, intervalMs)
      return { status: 'started', recovered }
    })
    return loop.starting
  }

  /** Run one recovery sweep and isolate backend failures from the reaper loop. */
  private async runReaperSweep(
    phase: 'startup' | 'periodic',
  ): Promise<number | null> {
    try {
      const handled = await this.backend.recoverStuckJobs!(
        this.visibilityTimeoutMs,
      )
      this.reaperFailures = 0
      if (handled > 0) {
        this.log.warn({ handled }, 'reaper recovered stuck jobs')
        this.emit({
          kind: 'reaper-recovered',
          handled,
          saturated: handled >= REAPER_SATURATION_HINT,
        })
      }
      return handled
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err)
      this.reaperFailures++
      const level =
        this.reaperFailures === ESCALATE_AFTER_FAILURES ? 'error' : 'warn'
      this.log[level](
        { err, phase, failures: this.reaperFailures },
        'reaper sweep failed; will retry next interval',
      )
      this.emit({ kind: 'reaper-error', phase, message })
      return null
    }
  }

  /** Arm the next reaper tick. Unref'd — the reaper never keeps a process alive. */
  private armReaper(tick: () => Promise<void>, intervalMs: number): void {
    const timer = setTimeout(() => {
      this.reaperTimer = null
      void tick()
    }, intervalMs)
    timer.unref?.()
    this.reaperTimer = timer
  }

  /** Stop the reaper started by {@link startReaper}. Safe to call twice. */
  stopReaper(): void {
    this.reaper = null
    if (this.reaperTimer) {
      clearTimeout(this.reaperTimer)
      this.reaperTimer = null
    }
  }

  /**
   * Drain the queue on process signals, so forgetting to wire shutdown is the
   * loud path rather than the silent one.
   *
   * Skipping the drain is expensive and invisible: in-flight jobs die
   * mid-handler, sit `active` until the visibility timeout expires, burn an
   * attempt each, and re-run their side effects from the top. A deploy is
   * therefore a steady source of duplicated external writes. That is not a
   * hypothetical — the first production consumer of this library had a working
   * DDP graceful-shutdown handler and never called {@link shutdown}, because it
   * was not discoverable at the point where shutdown was being thought about.
   *
   * Not enabled by default: an import must never mutate global process state as
   * a side effect. Call it explicitly.
   *
   * This does NOT call `process.exit()`. Exiting is the host application's
   * decision — a library that exits on your behalf is unusable inside a
   * framework with its own shutdown sequence (Meteor, Next, Nest all have one).
   * Await the returned drain instead, then exit when you are ready.
   *
   * Until the drain ends, a repeated signal is logged and does not kill the
   * process. After it ends the listeners are removed, and a signal that arrived
   * meanwhile is sent to the process again. A framework that re-raises the
   * signal to exit (NestJS `enableShutdownHooks`) therefore still exits, after
   * the drain. The signal can end the process before asynchronous work after
   * `await queue.draining` finishes.
   *
   * @param opts.signals which signals to handle. Default: SIGTERM, SIGINT.
   * @param opts.timeoutMs drain budget, passed to {@link shutdown}. Must fit
   *   inside your platform's kill deadline, or the platform wins.
   * @returns an uninstall function that removes exactly the listeners this
   *   added — never `removeAllListeners`, which would clobber a host
   *   application's own handlers.
   */
  installSignalHandlers(
    opts: { signals?: NodeJS.Signals[]; timeoutMs?: number } = {},
  ): () => void {
    const signals = opts.signals ?? (['SIGTERM', 'SIGINT'] as NodeJS.Signals[])
    const timeoutMs = opts.timeoutMs
    const registered: Array<[NodeJS.Signals, () => void]> = []

    const uninstall = (): void => {
      for (const [signal, handler] of registered) {
        process.removeListener(signal, handler)
      }
    }

    const afterDrain = (): void => {
      uninstall()
      const signal = this.deferredSignal
      this.deferredSignal = null
      if (!signal) return
      // A host that awaits the drain may want to exit in its own way.
      setImmediate(() => process.kill(process.pid, signal))
    }

    const onSignal = (signal: NodeJS.Signals) => () => {
      if (this.signalDrain) {
        // Dying here would cut handlers off mid-write. The drain has a
        // deadline, so hold the signal back until it ends. Do not drop it: the
        // host may have sent it to end the process.
        this.deferredSignal = signal
        this.log.warn(
          { signal },
          'second shutdown signal received; drain already in progress',
        )
        void this.signalDrain.then(afterDrain)
        return
      }
      this.log.info({ signal, timeoutMs }, 'signal received; draining queue')
      this.signalDrain = this.shutdown(timeoutMs).catch((err: unknown) => {
        // Never let a drain failure become an unhandled rejection that takes
        // the process down harder than the signal already would.
        this.log.error({ err, signal }, 'error draining queue on signal')
      })
      // A host that lingers after the drain must stay killable.
      void this.signalDrain.then(afterDrain)
    }

    for (const signal of signals) {
      const handler = onSignal(signal)
      // Not `once`: that would restore the default action, which is to die,
      // for the second signal.
      process.on(signal, handler)
      registered.push([signal, handler])
    }

    return uninstall
  }

  /**
   * The in-flight signal-triggered drain, if any. Exposed so a host can await
   * the same drain its signal handler started instead of racing it.
   */
  get draining(): Promise<void> | null {
    return this.signalDrain
  }

  /**
   * Stop claims immediately, allow a grace period, then cancel and release any
   * remaining managed claims. The grace period also covers claims already sent
   * to the backend: a job they return is released. Release writes get a
   * separate fixed one-second bound, and so does closing the backend, so a
   * broken backend cannot hang process shutdown.
   */
  async shutdown(timeoutMs = 30000): Promise<void> {
    this.isShuttingDown = true
    this.stopReaper()

    if (this.unsubscribePush) {
      this.unsubscribePush()
      this.unsubscribePush = null
    }
    for (const state of this.processors.values()) {
      state.running = false
      this.cancelInlineSlotWaiters(state)
    }
    this.wakePollLoops()

    const graceMs = Number.isFinite(timeoutMs) && timeoutMs > 0 ? timeoutMs : 0
    await this.waitWithin(this.workSettled(), graceMs)

    const remaining = [...this.managedRuns]
    for (const run of remaining) {
      run.stopHeartbeat()
      if (!run.controller.signal.aborted) {
        run.controller.abort(new Error('job queue shutdown'))
      }
    }
    for (const run of remaining) {
      this.releaseForShutdown(run.handle).catch((err: unknown) => {
        this.log.warn(
          { err, jobId: run.handle.id },
          'failed to release job during shutdown',
        )
      })
    }
    // Includes the release of a claim that landed as the grace period ended.
    if (this.releasesInFlight.size > 0) {
      await this.waitWithin(
        Promise.all(this.releasesInFlight).then(() => undefined),
        SHUTDOWN_RELEASE_WAIT_MS,
      )
    }

    await this.shutdownBackend(timeoutMs)
  }

  /**
   * Close the backend, for at most the release bound. A frozen Mongo never
   * answers the change-stream close, and shutdown must still end.
   */
  private async shutdownBackend(timeoutMs: number): Promise<void> {
    let late = false
    const closing = Promise.resolve(this.backend.shutdown(timeoutMs))
    closing.catch((err: unknown) => {
      if (!late) return // The caller gets this one.
      this.log.warn({ err }, 'backend shutdown failed after its deadline')
    })
    await this.waitWithin(closing, SHUTDOWN_RELEASE_WAIT_MS)
    late = true
  }

  /**
   * Resolve once no claim, managed run or release is in flight. Each one can
   * start the next (a claim lands, so its release begins), so look again after
   * every wait.
   */
  private async workSettled(): Promise<void> {
    for (;;) {
      const work = [
        ...this.claimsInFlight,
        ...this.releasesInFlight,
        ...[...this.managedRuns].map((run) => run.settled),
      ]
      if (work.length === 0) return
      await Promise.all(work)
    }
  }

  /**
   * Make shutdown wait for a backend claim. Call the returned function once the
   * reply is handled: after any run or release it leads to has begun.
   */
  private holdForClaim(): () => void {
    return holdIn(this.claimsInFlight)
  }

  private acquireInlineSlot(state: ProcessorState): Promise<boolean> {
    if (!state.running || this.isShuttingDown) return Promise.resolve(false)
    if (state.activeCount < state.config.concurrency) {
      state.activeCount++
      return Promise.resolve(true)
    }
    return new Promise((resolve) => {
      state.inlineSlotWaiters.push(resolve)
    })
  }

  private releaseInlineSlot(state: ProcessorState): void {
    state.activeCount--
    while (state.inlineSlotWaiters.length > 0) {
      const waiter = state.inlineSlotWaiters.shift()
      if (!waiter) return
      if (!state.running || this.isShuttingDown) {
        waiter(false)
        continue
      }
      state.activeCount++
      waiter(true)
      return
    }
  }

  private cancelInlineSlotWaiters(state: ProcessorState): void {
    for (const waiter of state.inlineSlotWaiters.splice(0)) waiter(false)
  }

  /** Release a claim this queue will not run. {@link shutdown} waits for it. */
  private async releaseForShutdown(handle: JobHandle<unknown>): Promise<void> {
    const settled = holdIn(this.releasesInFlight)
    try {
      await this.writeShutdownRelease(handle)
    } finally {
      settled()
    }
  }

  private async writeShutdownRelease(
    handle: JobHandle<unknown>,
  ): Promise<void> {
    // Same bound as the shutdown release wait: a retry never outlives it.
    const deadline = Date.now() + SHUTDOWN_RELEASE_WAIT_MS
    const result = await this.retryLifecycleWrite(
      handle,
      'release',
      () => handle.release(),
      { deadlineAt: () => deadline },
    )
    if (result.status === 'superseded') {
      this.emit({
        kind: 'superseded',
        type: handle.type,
        jobId: handle.id,
        durationMs: Math.max(
          0,
          Date.now() - localClaimTime(handle),
        ),
        reason: 'queued follow-up already covers this work',
      })
      return
    }
    if (result.status !== 'released') {
      this.log.warn(
        { jobId: handle.id, result },
        'job release did not apply during shutdown',
      )
      return
    }
    this.emit({
      kind: 'shutdown-released',
      type: handle.type,
      jobId: handle.id,
    })
  }

  /**
   * Background poll loop - catches jobs missed by inline processing.
   * Runs at pollInterval as fallback (other servers, crash recovery).
   * Includes error handling with exponential backoff.
   */
  private async startProcessorLoop(state: ProcessorState): Promise<void> {
    // The first poll is 60s away under push, and the stream only reports new
    // jobs. Claim what was already waiting now.
    if (this.unsubscribePush) await this.fillSlots(state, true)

    while (state.running && !this.isShuttingDown) {
      // Wait for poll interval (or backoff if in error state)
      const claimNow = await this.sleep(
        state,
        state.backoffMs || state.config.pollInterval,
      )
      if (!claimNow) continue
      await this.fillSlots(state, true)
    }
  }

  /** Run one processor claim through the shared managed execution chain. */
  private async processJob(state: ProcessorState, job: Job): Promise<void> {
    try {
      await this.executeManagedChain(
        this.createHandle(job),
        state.handler,
        DEFAULT_MAX_DRAINS,
        state.config.heartbeatIntervalMs,
      )
    } catch (err) {
      this.log.error({ err, jobId: job.id, type: job.type }, 'job handler failed')
    } finally {
      state.activeCount--
      this.tryProcessNext(state.type)
    }
  }

  /**
   * Hand an event to the configured sink.
   *
   * Wrapped: a throwing sink is a bug in the consumer's metrics code, and it
   * must not be able to fail a job or kill a worker. Reported through the
   * logger so it is visible rather than swallowed.
   */
  private emit(event: JobEvent): void {
    if (!this.onJobEvent) return
    const report = (err: unknown): void => {
      this.log.warn({ err, kind: event.kind }, 'onJobEvent sink threw')
    }
    try {
      // The type says void, but TypeScript lets an async function through.
      const returned: unknown = this.onJobEvent(event)
      if (returned) Promise.resolve(returned).catch(report)
    } catch (err) {
      report(err)
    }
  }

  private warnLeaseLost(jobId: string, op: string, type?: string): void {
    this.log.warn(
      { jobId, op },
      'lease lost; skipping lifecycle write — job owned by another worker',
    )
    if (type) this.emit({ kind: 'lease-lost', type, jobId, op })
  }

  /** Bind a raw processor claim to the backend's fenced lifecycle methods. */
  private createHandle<T>(job: Job<T>): JobHandle<T> {
    const claimToken = job.claimToken
    return {
      ...job,
      status: 'active',
      complete: () => this.backend.complete(job.id, claimToken),
      fail: (reason: string) =>
        this.backend.fail(job.id, reason, claimToken),
      failFatal: (reason: string) =>
        this.backend.failFatal(job.id, reason, claimToken),
      heartbeat: () => this.backend.heartbeat(job.id, claimToken),
      release: () => this.backend.release(job.id, claimToken),
      log: (message: string) => {
        this.backend.log(job.id, message).catch((err: unknown) => {
          this.log.warn({ err, jobId: job.id }, 'failed to write job log entry')
        })
      },
    }
  }

  /** Strip every lifecycle method before exposing a claim to a handler. */
  private jobView<T>(handle: JobHandle<T>): Job<T> {
    return {
      id: handle.id,
      type: handle.type,
      data: handle.data,
      status: handle.status,
      attempt: handle.attempt,
      maxAttempts: handle.maxAttempts,
      priority: handle.priority,
      dedupeKey: handle.dedupeKey,
      dedupeScope: handle.dedupeScope,
      runAt: handle.runAt,
      createdAt: handle.createdAt,
      claimedAt: handle.claimedAt,
      completedAt: handle.completedAt,
      failedAt: handle.failedAt,
      failReason: handle.failReason,
      claimToken: handle.claimToken,
    }
  }

  private runAdmissionOpen(): boolean {
    return !this.isShuttingDown
  }

  private shutdownAdmissionError(cause?: unknown): Error {
    return new Error('JobQueue is shutting down; no new runs are accepted', {
      cause,
    })
  }

  private assertRunAdmission(): void {
    if (!this.runAdmissionOpen()) throw this.shutdownAdmissionError()
  }

  private async rejectClaimAfterShutdown<T>(
    handle: JobHandle<T>,
  ): Promise<never> {
    try {
      await this.releaseForShutdown(handle)
    } catch (err) {
      this.log.warn(
        { err, jobId: handle.id },
        'failed to release claim rejected during shutdown',
      )
      throw this.shutdownAdmissionError(err)
    }
    throw this.shutdownAdmissionError()
  }

  private assertValidMaxDrains(maxDrains: number): void {
    if (
      !Number.isFinite(maxDrains) ||
      maxDrains < 0 ||
      !Number.isInteger(maxDrains)
    ) {
      throw new Error(
        `maxDrains must be a non-negative finite integer, got ${maxDrains}`,
      )
    }
  }

  private async executeManagedChain<T>(
    initial: JobHandle<T>,
    handler: JobHandler<T>,
    maxDrains: number,
    heartbeatIntervalMs?: number,
  ): Promise<void> {
    let current: JobHandle<T> | null = initial
    let drains = 0
    let preservedError: { value: unknown } | null = null

    while (current) {
      let result: ManagedExecutionResult
      try {
        result = await this.executeManaged(
          current,
          handler,
          heartbeatIntervalMs,
        )
      } catch (err) {
        if (preservedError) throw preservedError.value
        throw err
      }

      if (result.status === 'superseded' && !preservedError) {
        preservedError = { value: result.handlerError }
      }
      if (
        result.status === 'stopped' ||
        !current.dedupeKey ||
        drains >= maxDrains ||
        !this.runAdmissionOpen()
      ) {
        break
      }

      let follower: JobHandle<T> | null
      const claimHandled = this.holdForClaim()
      try {
        follower = await this.backend.claimNextByKey<T>(
          current.type,
          current.dedupeKey,
        )
      } catch (err) {
        if (preservedError) throw preservedError.value
        throw err
      } finally {
        // No await from here to executeManaged, so shutdown sees no gap.
        claimHandled()
      }
      if (!follower) break
      current = follower
      drains++
    }

    if (preservedError) throw preservedError.value
  }

  private beginManagedRun<T>(handle: JobHandle<T>): ManagedRun | null {
    if (!this.runAdmissionOpen()) return null

    const controller = new AbortController()
    let resolveSettled!: () => void
    const settled = new Promise<void>((resolve) => {
      resolveSettled = resolve
    })
    const run: ManagedRun = {
      handle: handle as JobHandle<unknown>,
      controller,
      stopHeartbeat: () => undefined,
      settled,
      resolveSettled,
      leaseDeadlineAt: localClaimTime(handle) + this.visibilityTimeoutMs,
      writing: false,
    }
    this.managedRuns.add(run)
    return run
  }

  private async executeManaged<T>(
    handle: JobHandle<T>,
    handler: JobHandler<T>,
    heartbeatIntervalMs?: number,
  ): Promise<ManagedExecutionResult> {
    const run = this.beginManagedRun(handle)
    if (!run) return this.rejectClaimAfterShutdown(handle)

    run.stopHeartbeat = this.startManagedHeartbeat(run, heartbeatIntervalMs)

    const startedAt = Date.now()
    this.emit({
      kind: 'claimed',
      type: handle.type,
      jobId: handle.id,
      attempt: handle.attempt,
    })
    const context: JobContext = {
      signal: run.controller.signal,
      log: (message) => handle.log(message),
    }

    try {
      try {
        await handler(this.jobView(handle), context)
      } catch (handlerError) {
        if (handlerError instanceof LeaseHandoff) {
          // An aborted run already reported its loss, or is shutting down.
          if (!run.controller.signal.aborted) this.loseLease(run, 'journal')
          return { status: 'stopped' }
        }
        // The heartbeat keeps running: a retried failure write must not let
        // the lease lapse. The finally block below stops it.
        if (run.controller.signal.aborted) throw handlerError

        const reason =
          handlerError instanceof Error
            ? handlerError.message
            : String(handlerError)
        const fatal = handlerError instanceof FatalJobError
        try {
          if (fatal) {
            const result = await this.writeManaged(run, 'failFatal', () =>
              handle.failFatal(reason),
            )
            if (result.status === 'lease-lost') {
              this.loseLease(run, 'failFatal')
            } else if (result.status === 'failed-terminal') {
              this.emit({
                kind: 'fail-fatal',
                type: handle.type,
                jobId: handle.id,
                reason,
              })
            }
          } else {
            const result = await this.writeManaged(run, 'fail', () =>
              handle.fail(reason),
            )
            if (result.status === 'lease-lost') {
              this.loseLease(run, 'fail')
            } else if (result.status === 'superseded') {
              this.emit({
                kind: 'superseded',
                type: handle.type,
                jobId: handle.id,
                durationMs: Date.now() - startedAt,
                reason,
              })
              return { status: 'superseded', handlerError }
            } else if (
              result.status === 'retry-scheduled' ||
              result.status === 'failed-terminal'
            ) {
              this.emit({
                kind: 'failed',
                type: handle.type,
                jobId: handle.id,
                durationMs: Date.now() - startedAt,
                attempt: handle.attempt,
                maxAttempts: handle.maxAttempts,
                terminal: result.status === 'failed-terminal',
                reason,
              })
            }
          }
        } catch (recordingError) {
          throw new AggregateError(
            [handlerError, recordingError],
            'handler and failure recording both failed',
          )
        }
        throw handlerError
      }

      if (run.controller.signal.aborted) return { status: 'stopped' }
      const result = await this.writeManaged(run, 'complete', () =>
        handle.complete(),
      )
      if (result.status === 'lease-lost') {
        this.loseLease(run, 'complete')
        return { status: 'stopped' }
      }
      if (result.status !== 'completed') return { status: 'stopped' }
      this.emit({
        kind: 'completed',
        type: handle.type,
        jobId: handle.id,
        durationMs: Date.now() - startedAt,
      })
      return { status: 'completed' }
    } finally {
      run.stopHeartbeat()
      this.managedRuns.delete(run)
      run.resolveSettled()
    }
  }

  /** Run one managed terminal write with retry, fenced by the run's lease. */
  private writeManaged<R>(
    run: ManagedRun,
    operation: string,
    write: () => Promise<R>,
  ): Promise<R> {
    return this.retryLifecycleWrite(
      run.handle,
      operation,
      async () => {
        run.writing = true
        try {
          return await write()
        } catch (err) {
          // Clear only on a throw: the retry window needs renewals. After a
          // write returns, the job is settled, and a heartbeat that started
          // before the write must not report its result as a lost lease.
          run.writing = false
          throw err
        }
      },
      { signal: run.controller.signal, deadlineAt: () => run.leaseDeadlineAt },
    )
  }

  /**
   * Retry a lifecycle write that threw, with capped exponential backoff.
   *
   * A write that returns is final, even `lease-lost`; only a throw means the
   * outcome is unknown. A retry is safe: every write is fenced by the claim
   * token, so a write that already applied comes back as a miss, not a second
   * effect. Without the retry, a lost ack left a succeeded job `active` until
   * the reaper reran it.
   *
   * Retrying stops when the signal aborts (shutdown, lease loss), when the
   * next attempt would start past the deadline, or after the max tries. The
   * last error is then rethrown.
   */
  private async retryLifecycleWrite<R>(
    handle: JobHandle<unknown>,
    operation: string,
    write: () => Promise<R>,
    bounds: { signal?: AbortSignal; deadlineAt: () => number },
  ): Promise<R> {
    let delayMs = WRITE_RETRY_BASE_MS
    for (let attempt = 1; ; attempt++) {
      try {
        return await write()
      } catch (err) {
        if (
          attempt >= WRITE_RETRY_MAX_TRIES ||
          bounds.signal?.aborted ||
          Date.now() + delayMs >= bounds.deadlineAt()
        ) {
          throw err
        }
        this.log.warn(
          {
            err,
            jobId: handle.id,
            type: handle.type,
            operation,
            attempt,
            retryInMs: delayMs,
          },
          'job lifecycle write failed; retrying',
        )
        await sleepUnlessAborted(delayMs, bounds.signal)
        if (bounds.signal?.aborted) throw err
        delayMs = Math.min(delayMs * 2, WRITE_RETRY_MAX_MS)
      }
    }
  }

  private loseLease(run: ManagedRun, operation: string): void {
    run.stopHeartbeat()
    if (!run.controller.signal.aborted) {
      run.controller.abort(new LeaseLostError(operation))
    }
    this.warnLeaseLost(run.handle.id, operation, run.handle.type)
  }

  /**
   * Self-schedule heartbeats and enforce the local lease deadline independently.
   * A failed or hung renewal never lets the handler run past the last confirmed
   * lease window.
   */
  private startManagedHeartbeat(
    run: ManagedRun,
    intervalOverride?: number,
  ): () => void {
    const intervalMs =
      intervalOverride ??
      Math.max(1, Math.floor(this.visibilityTimeoutMs / 3))
    let heartbeatTimer: ReturnType<typeof setTimeout> | null = null
    let deadlineTimer: ReturnType<typeof setTimeout> | null = null
    let stopped = false

    const stop = (): void => {
      if (stopped) return
      stopped = true
      if (heartbeatTimer) clearTimeout(heartbeatTimer)
      if (deadlineTimer) clearTimeout(deadlineTimer)
      heartbeatTimer = null
      deadlineTimer = null
      run.controller.signal.removeEventListener('abort', stop)
    }
    const armDeadline = (): void => {
      if (stopped || run.controller.signal.aborted) return
      if (deadlineTimer) clearTimeout(deadlineTimer)
      deadlineTimer = setTimeout(
        () => this.loseLease(run, 'heartbeat-deadline'),
        Math.max(0, run.leaseDeadlineAt - Date.now()),
      )
      deadlineTimer.unref?.()
    }
    const scheduleHeartbeat = (): void => {
      if (stopped || run.controller.signal.aborted) return
      heartbeatTimer = setTimeout(() => {
        heartbeatTimer = null
        void beat()
      }, intervalMs)
      heartbeatTimer.unref?.()
    }
    const beat = async (): Promise<void> => {
      if (stopped || run.controller.signal.aborted) return
      // A terminal write is in flight. A renewal now could race it and report
      // a false lease loss for a job the write just finished.
      if (run.writing) {
        scheduleHeartbeat()
        return
      }
      // Time the renewal from before the request: the backend stamps the
      // lease while the request is in flight, so this never runs late.
      const sentAt = Date.now()
      try {
        const result = await run.handle.heartbeat()
        if (stopped || run.controller.signal.aborted) return
        if (run.writing) {
          scheduleHeartbeat()
          return
        }
        if (result === 'lease-lost') {
          this.loseLease(run, 'heartbeat')
          return
        }
        run.leaseDeadlineAt = sentAt + this.visibilityTimeoutMs
        armDeadline()
      } catch (err) {
        this.log.warn(
          { err, jobId: run.handle.id },
          'failed to heartbeat active job',
        )
      }
      scheduleHeartbeat()
    }

    run.controller.signal.addEventListener('abort', stop, { once: true })
    armDeadline()
    scheduleHeartbeat()
    return stop
  }

  /** Await work for at most ms and always clear the bound timer. */
  private async waitWithin(work: Promise<void>, ms: number): Promise<void> {
    if (ms <= 0) return
    let timer: ReturnType<typeof setTimeout> | undefined
    const timeout = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, ms)
      timer.unref?.()
    })
    try {
      await Promise.race([work, timeout])
    } finally {
      clearTimeout(timer)
    }
  }

  /**
   * Park a poll loop. Resolves `true` when the loop must claim, or `false` when
   * {@link pollWithin} wants the loop to work out a shorter wait.
   *
   * The poll loops park here for a full `pollInterval` between sweeps — 60s
   * when push is active. A plain `setTimeout` left `shutdown()` resolving
   * while an armed timer still held the event loop open, so a process that
   * awaited a graceful shutdown sat there for up to a minute before exiting.
   * Keeping the timer on the processor lets {@link wakePollLoops} clear it and
   * wake the loop, which then sees the shutdown flag and returns.
   */
  private sleep(state: ProcessorState, ms: number): Promise<boolean> {
    return new Promise((resolve) => {
      state.sleep = {
        dueAt: Date.now() + ms,
        resolve,
        timer: setTimeout(() => {
          state.sleep = null
          resolve(true)
        }, ms),
      }
    })
  }

  /** End a processor's sleep early, if its loop is asleep. */
  private endSleep(state: ProcessorState, claimNow: boolean): void {
    if (!state.sleep) return
    clearTimeout(state.sleep.timer)
    state.sleep.resolve(claimNow)
    state.sleep = null
  }

  /**
   * Make a parked poll loop claim within `ms`, which must be the wait the loop
   * would now choose for itself. Only ever shortens a sleep, so repeated
   * failures cannot postpone a retry.
   */
  private pollWithin(state: ProcessorState, ms: number): void {
    if (state.sleep && state.sleep.dueAt > Date.now() + ms) {
      this.endSleep(state, false)
    }
  }

  /** Wake every parked poll loop at once. Each re-checks its run flags. */
  private wakePollLoops(): void {
    for (const state of this.processors.values()) this.endSleep(state, true)
  }
}

/** Put a promise in `set` until the returned function is called. */
function holdIn(set: Set<Promise<void>>): () => void {
  let resolve!: () => void
  const held = new Promise<void>((done) => {
    resolve = done
  })
  set.add(held)
  return () => {
    set.delete(held)
    resolve()
  }
}

/** Sleep that ends early, without leaving a timer, when the signal aborts. */
function sleepUnlessAborted(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve()
    const done = (): void => {
      clearTimeout(timer)
      signal?.removeEventListener('abort', done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    signal?.addEventListener('abort', done, { once: true })
  })
}

// Global Backend Management

let globalBackend: IJobQueueBackend | null = null
let defaultQueue: JobQueue | null = null
let globalQueueOptions: GlobalQueueOptions = {}
let globalQueueScopeActive = false

function configuredQueue(
  backend: IJobQueueBackend,
  options: GlobalQueueOptions,
): JobQueue {
  const { logger = defaultLogger, ...queueOptions } = options
  return new JobQueue(backend, logger, queueOptions)
}

/** Set the global backend and options (call in startup or test setup). */
export function setGlobalBackend(
  backend: IJobQueueBackend,
  options: GlobalQueueOptions = {},
): void {
  const queue = configuredQueue(backend, options)
  globalBackend = backend
  globalQueueOptions = options
  defaultQueue = queue
}

/** Get the global backend. */
export function getGlobalBackend(): IJobQueueBackend | null {
  return globalBackend
}

/** Get the default queue instance. */
export function getDefaultQueue(): JobQueue {
  if (!defaultQueue) {
    throw new Error('JobQueue not initialized. Call setGlobalBackend() first.')
  }
  return defaultQueue
}

/** Create a JobQueue from the captured global config and explicit overrides. */
export function createJobQueue(
  backend?: IJobQueueBackend,
  overrides: GlobalQueueOptions = {},
): JobQueue {
  const selectedBackend = backend ?? globalBackend
  if (!selectedBackend) {
    throw new Error('JobQueue backend not set. Call setGlobalBackend() first.')
  }
  return configuredQueue(selectedBackend, {
    ...globalQueueOptions,
    ...overrides,
  })
}

/**
 * Run a callback with a temporary global queue, then restore the exact prior
 * global state and shut down only the temporary queue.
 */
export async function withGlobalQueue<T>(
  backend: IJobQueueBackend,
  ...scope:
    | [callback: () => T | Promise<T>]
    | [options: GlobalQueueOptions, callback: () => T | Promise<T>]
): Promise<T> {
  const options = scope.length === 1 ? {} : scope[0]
  const callback = scope.length === 1 ? scope[0] : scope[1]
  if (globalQueueScopeActive) {
    throw new Error('A global JobQueue scope is already active.')
  }

  globalQueueScopeActive = true
  const priorBackend = globalBackend
  const priorQueue = defaultQueue
  const priorOptions = globalQueueOptions
  let temporaryQueue: JobQueue | null = null

  try {
    temporaryQueue = configuredQueue(backend, options)
    globalBackend = backend
    globalQueueOptions = options
    defaultQueue = temporaryQueue
    return await callback()
  } finally {
    globalBackend = priorBackend
    globalQueueOptions = priorOptions
    defaultQueue = priorQueue
    try {
      if (temporaryQueue) await temporaryQueue.shutdown()
    } finally {
      globalQueueScopeActive = false
    }
  }
}
