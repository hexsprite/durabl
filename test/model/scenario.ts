/**
 * Differential driver: run one generated scenario against a backend and the
 * reference model, and report where they disagree.
 */
import fc from 'fast-check'

import type { IJobQueueBackend } from '../../src/backends/IJobQueueBackend'
import { DedupeScopeConflictError } from '../../src/types'
import type { DedupeScope, JobStatus } from '../../src/types'

import {
  checkInvariants,
  checkNoLostJobs,
  type ModelJob,
  type ModelOp,
  NEVER_DUE_MS,
  ReferenceQueue,
} from './queueModel'

/** Small domains: collisions are where the interesting behaviour lives. */
export const TYPES = ['alpha', 'beta']
export const KEYS = ['k1', 'k2', 'k3']

/**
 * The property suite's defaults. The mutant tests use the same ones, so they
 * fail if the generator stops reaching what they break.
 */
export const DEFAULT_RUNS = 200
export const DEFAULT_SEED = 20260808

const specArb = fc.record({
  type: fc.constantFrom(...TYPES),
  dedupeKey: fc.option(fc.constantFrom(...KEYS), { nil: undefined }),
  // Mostly 'pending': only that scope queues a follower behind a held key.
  dedupeScope: fc.constantFrom<DedupeScope>('pending', 'pending', 'pending', 'pending+active'),
  priority: fc.integer({ min: 0, max: 3 }),
  delayMs: fc.constantFrom(0, 0, 0, NEVER_DUE_MS),
  maxAttempts: fc.integer({ min: 1, max: 3 }),
})

const slotArb = fc.nat(7)

const opArb: fc.Arbitrary<ModelOp> = fc.oneof(
  {
    arbitrary: specArb.map((spec): ModelOp => ({ kind: 'enqueue', spec })),
    weight: 4,
  },
  {
    arbitrary: fc.constantFrom(...TYPES).map((type): ModelOp => ({ kind: 'claim', type })),
    weight: 4,
  },
  { arbitrary: slotArb.map((slot): ModelOp => ({ kind: 'complete', slot })), weight: 2 },
  { arbitrary: slotArb.map((slot): ModelOp => ({ kind: 'fail', slot })), weight: 2 },
  {
    arbitrary: fc
      .record({ slot: slotArb, write: fc.constantFrom('complete' as const, 'fail' as const) })
      .map((r): ModelOp => ({ kind: 'replay', ...r })),
    weight: 1,
  },
)

/** One generated operation, in the shape fast-check can shrink. */
class Step implements fc.AsyncCommand<object, Scenario> {
  constructor(readonly op: ModelOp) {}

  check = (): boolean => true

  async run(_model: object, scenario: Scenario): Promise<void> {
    await scenario.step(this.op)
  }

  toString(): string {
    return JSON.stringify(this.op)
  }
}

/**
 * Generated scenarios. `fc.commands` rather than `fc.array`, because its
 * shrinker also drops the steps after the failing one. `replayPath` comes from
 * the `/*replayPath=...*\/` note in a failure report.
 */
export const scenarioArb = (replayPath?: string) =>
  fc.commands([opArb.map((op) => new Step(op))], {
    maxCommands: 24,
    size: 'max',
    ...(replayPath ? { replayPath } : {}),
  })

export function toModelJob(doc: {
  _id?: string
  id?: string
  type: string
  status: JobStatus
  attempt: number
  maxAttempts: number
  priority: number
  dedupeKey?: string
  dedupeScope?: DedupeScope
  runAt?: Date
}): ModelJob {
  return {
    id: (doc._id ?? doc.id) as string,
    type: doc.type,
    status: doc.status,
    attempt: doc.attempt,
    maxAttempts: doc.maxAttempts,
    priority: doc.priority,
    // Mongo stores an absent option as null.
    dedupeKey: doc.dedupeKey ?? undefined,
    dedupeScope: doc.dedupeScope ?? undefined,
    delayMs: 0,
    runAtMs: doc.runAt ? doc.runAt.getTime() : 0,
    executions: doc.attempt,
    terminalWrites: 0,
    raw: JSON.stringify(doc),
  }
}

interface Claim {
  id: string
  token: string | undefined
}

interface EndedClaim extends Claim {
  /** The write that ended the claim, and what the backend answered. */
  write: 'complete' | 'fail'
  answer: string
}

const TERMINAL: string[] = ['completed', 'failed', 'superseded']

export interface ScenarioOptions {
  /**
   * `true` for MongoJobQueue: a repeated write gets its first answer back.
   * `false` for the in-memory backends: it gets the miss (du-88w).
   */
  keepsReceipts: boolean
}

/** Compare what the backend stores with what the model says it must store. */
function compare(stored: ModelJob[], model: ReferenceQueue): string[] {
  const lost = checkNoLostJobs(stored, model.jobs.size)
  if (lost.length) return lost

  const byId = new Map(stored.map((j) => [j.id, j]))
  const violations: string[] = []
  for (const want of model.jobs.values()) {
    const got = byId.get(want.id)
    if (!got) {
      violations.push(`job ${want.id} is missing`)
      continue
    }
    for (const field of ['type', 'status', 'attempt', 'priority', 'dedupeKey'] as const) {
      if (got[field] !== want[field]) {
        violations.push(`job ${want.id} ${field}: stored ${got[field]}, expected ${want[field]}`)
      }
    }
  }
  return violations
}

export interface Scenario {
  /** Apply one operation. Throws when the backend and the model disagree. */
  step(op: ModelOp): Promise<void>
}

/**
 * Drive one scenario, checking the model and the invariants after every
 * operation.
 */
export function createScenario(
  backend: IJobQueueBackend,
  readAll: () => Promise<ModelJob[]>,
  { keepsReceipts }: ScenarioOptions,
): Scenario {
  const model = new ReferenceQueue()
  /** Claims the scenario holds, and claims it has already ended. */
  const held: Claim[] = []
  const ended: EndedClaim[] = []
  /** Terminal writes the backend reported as applied, per job. */
  const terminalWrites = new Map<string, number>()
  let violations: string[] = []

  const expectEqual = (what: string, got: unknown, want: unknown) => {
    if (got !== want) violations.push(`${what}: got ${String(got)}, expected ${String(want)}`)
  }
  const countTerminal = (id: string, status: string) => {
    if (status === 'completed' || status === 'failed-terminal' || status === 'superseded') {
      terminalWrites.set(id, (terminalWrites.get(id) ?? 0) + 1)
    }
  }
  const takeHeld = (slot: number) =>
    held.length ? held.splice(slot % held.length, 1)[0] : undefined

  const apply = async (op: ModelOp): Promise<void> => {
    switch (op.kind) {
      case 'enqueue': {
        const want = model.admission(op.spec)
        const { type, dedupeKey, dedupeScope, priority, maxAttempts, delayMs } = op.spec
        let id: string | null
        try {
          id = await backend.enqueue(type, {}, {
            dedupeKey,
            dedupeScope,
            priority,
            maxAttempts,
            delay: delayMs,
            backoffDelay: NEVER_DUE_MS,
          })
        } catch (err) {
          // Mixing scopes on one live key is a documented caller error.
          if (err instanceof DedupeScopeConflictError && want === 'scope-conflict') return
          throw err
        }
        if (want === 'scope-conflict') {
          violations.push(`enqueue returned ${id} instead of throwing a scope conflict`)
          return
        }
        expectEqual('enqueue admitted', id !== null, want === 'accept')
        if (id !== null && want === 'accept') model.add(id, op.spec)
        return
      }
      case 'claim': {
        const claimable = model.claimable(op.type)
        const before = new Map((await readAll()).map((j) => [j.id, j]))
        const claimed = await backend.claimNext(op.type)
        if (!claimed) {
          // Claimable work must never be withheld (the du-pz9 class).
          expectEqual(`claimNext(${op.type}) returned null with claimable jobs`, claimable.length, 0)
          return
        }
        const job = claimable.find((j) => j.id === claimed.id)
        if (!job) {
          violations.push(`claimNext(${op.type}) returned ${claimed.id}, which is not claimable`)
          return
        }
        // Order is priority, then runAt. Jobs that tie on both may come in any order.
        const urgent = Math.min(...claimable.map((j) => j.priority))
        expectEqual(`priority of claimed job ${job.id}`, job.priority, urgent)
        const oldest = Math.min(
          ...claimable
            .filter((j) => j.priority === job.priority)
            .map((j) => before.get(j.id)?.runAtMs ?? Infinity),
        )
        expectEqual(`runAt of claimed job ${job.id}`, before.get(job.id)?.runAtMs, oldest)
        model.claim(job)
        expectEqual(`attempt of claimed job ${job.id}`, claimed.attempt, job.attempt)
        held.push({ id: claimed.id, token: claimed.claimToken })
        return
      }
      case 'complete': {
        const claim = takeHeld(op.slot)
        if (!claim) return
        const { status } = await backend.complete(claim.id, claim.token)
        expectEqual(`complete(${claim.id})`, status, 'completed')
        countTerminal(claim.id, status)
        model.jobs.get(claim.id)!.status = 'completed'
        ended.push({ ...claim, write: 'complete', answer: status })
        return
      }
      case 'fail': {
        const claim = takeHeld(op.slot)
        if (!claim) return
        const want = model.fail(model.jobs.get(claim.id)!)
        const { status } = await backend.fail(claim.id, 'generated failure', claim.token)
        expectEqual(`fail(${claim.id})`, status, want)
        countTerminal(claim.id, status)
        ended.push({ ...claim, write: 'fail', answer: status })
        return
      }
      case 'replay': {
        const claim = ended[op.slot % ended.length]
        if (!claim) return
        const stored = async () => (await readAll()).find((j) => j.id === claim.id)?.raw
        const before = await stored()
        // Let the clock move, so a second write cannot re-stamp the same time.
        await new Promise((r) => setTimeout(r, 2))
        const { status } =
          op.write === 'complete'
            ? await backend.complete(claim.id, claim.token)
            : await backend.fail(claim.id, 'replayed failure', claim.token)
        const miss = TERMINAL.includes(model.jobs.get(claim.id)!.status)
          ? 'already-terminal'
          : 'lease-lost'
        const receipt = keepsReceipts && op.write === claim.write
        expectEqual(`replayed ${op.write}(${claim.id})`, status, receipt ? claim.answer : miss)
        if ((await stored()) !== before) {
          violations.push(`replayed ${op.write}(${claim.id}) changed the stored job`)
        }
        return
      }
    }
  }

  return {
    async step(op) {
      violations = []
      try {
        await apply(op)
      } catch (err) {
        // Contention and retry exhaustion are ordinary outcomes, not exceptions.
        violations.push(`${op.kind} threw: ${err instanceof Error ? err.message : String(err)}`)
      }
      const stored = (await readAll()).map((job) => ({
        ...job,
        terminalWrites: terminalWrites.get(job.id) ?? 0,
      }))
      violations.push(...compare(stored, model), ...checkInvariants(stored))
      if (violations.length) throw new Error(`${op.kind}: ${violations.join('; ')}`)
    },
  }
}

export async function runScenario(
  backend: IJobQueueBackend,
  steps: Iterable<fc.AsyncCommand<object, Scenario>>,
  readAll: () => Promise<ModelJob[]>,
  options: ScenarioOptions,
): Promise<void> {
  const real = createScenario(backend, readAll, options)
  await fc.asyncModelRun(() => ({ model: {}, real }), steps)
}
