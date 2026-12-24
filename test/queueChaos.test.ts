/**
 * Fault-injection chaos over the claim/lease invariants (du-btm Part B).
 *
 * Part A (queueProperties.test.ts) explores STATE-SPACE shapes: configurations
 * nobody assembled by hand. This explores FAILURE interleavings: what breaks
 * when a write is dropped, duplicated, delayed or thrown. The two find different
 * things and both are needed — du-pz9 was a Part A defect, whereas a lost
 * `complete()` is only reachable this way.
 *
 * Faults are injected at the backend seam rather than by killing processes; the
 * reasoning is on FaultyBackend. Everything is driven by a seeded PRNG so any
 * failure replays exactly — the seed is printed on failure, and the replay
 * property below proves that guarantee holds.
 */
import type { Collection, Db } from 'mongodb'
import { afterAll, afterEach, beforeEach, describe, expect, it } from 'vitest'

import { MongoJobQueue } from '../src/backends/MongoJobQueue'
import { DedupeScopeConflictError, type DedupeScope, type JobDoc } from '../src/types'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import {
  type FaultProfile,
  type InjectedFault,
  makeFaultyBackend,
  makeRng,
} from './model/FaultyBackend'
import { checkInvariants, checkNoLostJobs, type ModelJob } from './model/queueModel'
import { toModelJob } from './model/scenario'

/**
 * Fixed seed set: deterministic, and finishes fast enough for every PR. Seed 47
 * is the one that sends a stale write to a job another claim holds.
 */
const DEFAULT_SEEDS = '1,7,13,42,47,99'
const SEEDS = (process.env.CHAOS_SEEDS ?? DEFAULT_SEEDS)
  .split(',')
  .map((s) => Number(s.trim()))
  .filter((n) => Number.isFinite(n))

const PROFILE: FaultProfile = {
  rate: 0.35,
  kinds: ['drop', 'throw', 'duplicate', 'delay'],
  // The lifecycle writes. Deliberately not `startup`/`shutdown`: faulting those
  // tests the harness, not the queue.
  methods: ['enqueue', 'claimNext', 'complete', 'fail', 'heartbeat', 'log', 'appendStep'],
  delayMs: 3,
}

const KEYS = ['k1', 'k2', 'k3']
const SCOPES: DedupeScope[] = ['pending', 'pending+active']

/**
 * Record what reaches the real backend, underneath the fault injector: the ids
 * it created, and how many times a caller's write made each job terminal.
 */
function observe(real: MongoJobQueue, collection: Collection<JobDoc>) {
  const enqueued = new Set<string>()
  const terminalWrites = new Map<string, number>()

  const enqueue = real.enqueue.bind(real)
  real.enqueue = async (...args) => {
    const id = await enqueue(...args)
    if (id !== null) enqueued.add(id)
    return id
  }

  // Judge from the stored document, not the answer: a repeated write may get
  // the first answer back without writing anything.
  const violations: string[] = []
  /** Stale-token writes that met an active job: what the lease fence is for. */
  const stale = { atReclaimed: 0 }
  const counted = async <T>(
    name: 'complete' | 'fail',
    jobId: string,
    token: string | undefined,
    write: () => Promise<T>,
  ): Promise<T> => {
    const read = () => collection.findOne({ _id: jobId })
    const before = await read()
    if (before?.status === 'active' && before.claimToken !== token) stale.atReclaimed++
    const result = await write()
    const after = await read()
    const stamp = (doc: JobDoc | null) =>
      `${doc?.status}|${doc?.attempt}|${doc?.completedAt?.getTime()}|${doc?.failedAt?.getTime()}`
    if (stamp(after) === stamp(before)) return result
    if (after && !['pending', 'active'].includes(after.status)) {
      terminalWrites.set(jobId, (terminalWrites.get(jobId) ?? 0) + 1)
    }
    // Only the holder of the lease may write. `complete` also rescues a job the
    // reaper failed while its worker was still running.
    const holds =
      before?.claimToken === token &&
      (before?.status === 'active' || (name === 'complete' && before?.status === 'failed'))
    if (!holds) violations.push(`stale ${name}() changed job ${jobId}`)
    return result
  }
  const complete = real.complete.bind(real)
  real.complete = (jobId, token) =>
    counted('complete', jobId, token, () => complete(jobId, token))
  const fail = real.fail.bind(real)
  real.fail = (jobId, reason, token) =>
    counted('fail', jobId, token, () => fail(jobId, reason, token))

  return { enqueued, terminalWrites, violations, stale }
}

/**
 * Drive a fault-injected workload and return the violations plus the observed
 * job set, so a caller can assert on both.
 */
async function chaosRun(
  db: Db,
  seed: number,
): Promise<{
  violations: string[]
  jobs: ModelJob[]
  injected: InjectedFault[]
  staleAtReclaimed: number
  collection: Collection<JobDoc>
}> {
  const real = new MongoJobQueue({
    db,
    collectionName: uniqueCollectionName('chaos_jobs'),
  })
  const collection = real.getCollection()
  await real.startup()
  const seen = observe(real, collection)

  const { backend, injected } = makeFaultyBackend(real, PROFILE, seed)
  const rng = makeRng(seed ^ 0x5f3759df)
  const violations: string[] = []
  /** Journal steps a caller was told are stored. */
  const acked: { jobId: string; seq: number }[] = []
  /** Every claim so far; old ones become stale after a reap and reclaim. */
  const claims: { jobId: string; token: string }[] = []

  /** Append a step under `claim`, and check the lease fence held. */
  const append = async (claim: { jobId: string; token: string }, seq: number) => {
    const before = await collection.findOne({ _id: claim.jobId })
    const current = before?.status === 'active' && before.claimToken === claim.token
    const result = await backend.appendStep!(claim.jobId, claim.token, {
      seq,
      name: `step-${seq}`,
      result: seq,
      ts: new Date(),
    })
    // A 'drop' fault returns nothing: the write never reached the backend.
    if (result?.status !== 'appended' && result?.status !== 'already-recorded') return
    if (!current) violations.push(`stale claim appended step ${seq} to job ${claim.jobId}`)
    acked.push({ jobId: claim.jobId, seq })
  }

  for (let step = 0; step < 40; step++) {
    const key = KEYS[Math.floor(rng() * KEYS.length)]!
    const scope = SCOPES[Math.floor(rng() * SCOPES.length)]!
    const roll = rng()
    try {
      if (roll < 0.4) {
        // No backoff, so a reaped job is claimed again while its first claim
        // is still around to misbehave.
        await backend.enqueue(
          'chaos',
          { step },
          { dedupeKey: key, dedupeScope: scope, backoffDelay: 0 },
        )
      } else if (roll < 0.7) {
        const claimed = await backend.claimNext('chaos')
        if (claimed) {
          const claim = { jobId: claimed.id, token: claimed.claimToken! }
          claims.push(claim)
          await append(claim, 0)
          await append(claim, 1)
          // Half the claims are abandoned without a terminal write — this is
          // what worker death actually looks like from the queue's side.
          if (rng() < 0.5) {
            await backend.complete(claimed.id, claimed.claimToken)
          }
        }
      } else if (roll < 0.8) {
        const claim = claims[Math.floor(rng() * claims.length)]
        if (claim) {
          // A worker that stalled past its lease wakes up and writes.
          await append(claim, Math.floor(rng() * 4))
          if (rng() < 0.5) await backend.complete(claim.jobId, claim.token)
          else await backend.fail(claim.jobId, 'late failure', claim.token)
        }
      } else {
        // Reaper sweep with a zero window so every active lease looks expired.
        await real.recoverStuckJobs(0)
      }
    } catch (err) {
      // Injected faults surface as throws by design, and mixing scopes on a key
      // is a documented caller error. Anything else is the queue's own.
      const expected =
        err instanceof DedupeScopeConflictError ||
        (err instanceof Error && err.message.startsWith('injected fault'))
      if (!expected) violations.push(`step ${step} threw: ${String(err)}`)
    }
  }

  const jobs = (await collection.find({}).toArray()).map((doc) => ({
    ...toModelJob(doc),
    terminalWrites: seen.terminalWrites.get(doc._id) ?? 0,
  }))
  for (const job of jobs) {
    const seqs = (await real.readSteps(job.id)).map((s) => s.seq)
    if (new Set(seqs).size !== seqs.length) {
      violations.push(`job ${job.id} journal repeats a seq: ${seqs.join(',')}`)
    }
    for (const step of acked.filter((a) => a.jobId === job.id)) {
      if (!seqs.includes(step.seq)) {
        violations.push(`job ${job.id} lost acknowledged step ${step.seq}`)
      }
    }
  }
  await real.shutdown()
  violations.push(...seen.violations)
  violations.push(...checkNoLostJobs(jobs, seen.enqueued.size), ...checkInvariants(jobs))
  return { violations, jobs, injected, staleAtReclaimed: seen.stale.atReclaimed, collection }
}

describe('claim/lease invariants survive fault injection', () => {
  let db: Db
  let collection: Collection<JobDoc> | undefined

  beforeEach(async () => {
    ;({ db } = await getMongo())
  })

  afterEach(async () => {
    await collection?.drop().catch(() => {
      /* already gone */
    })
    collection = undefined
  })

  afterAll(async () => {
    await closeMongo()
  })

  for (const seed of SEEDS) {
    it(`holds every invariant under faults (seed ${seed})`, async () => {
      const run = await chaosRun(db, seed)
      collection = run.collection
      // On failure the seed is in the test name, which is the replay handle.
      expect(run.violations).toEqual([])
    })
  }

  it('reaches what it checks, and no dedupeKey ever holds two active jobs', async () => {
    const kinds = new Set<string>()
    let staleAtReclaimed = 0
    for (const seed of SEEDS) {
      const run = await chaosRun(db, seed)
      staleAtReclaimed += run.staleAtReclaimed
      run.injected.filter((f) => f.method === 'appendStep').forEach((f) => kinds.add(f.kind))
      const active = run.jobs.filter((j) => j.status === 'active')
      const slots = active
        .filter((j) => j.dedupeKey)
        .map((j) => j.dedupeKey)
      expect(new Set(slots).size, `seed ${seed}`).toBe(slots.length)
      await run.collection.drop().catch(() => {
        /* already gone */
      })
    }
    // Without these the appendStep and lease-fence checks could pass by never
    // running. They describe the default seeds, not any one replayed seed.
    if (process.env.CHAOS_SEEDS !== undefined) return
    expect(staleAtReclaimed).toBeGreaterThan(0)
    expect([...kinds].sort()).toEqual(['delay', 'drop', 'duplicate', 'throw'])
  })

  it('replays a seed identically, which is what makes a failure actionable', async () => {
    const first = await chaosRun(db, 12345)
    await first.collection.drop().catch(() => {})
    const second = await chaosRun(db, 12345)
    await second.collection.drop().catch(() => {})

    // Same seed, same decisions: the observable shape of the run must match.
    const shape = (jobs: ModelJob[]) =>
      jobs
        .map((j) => `${j.type}|${j.dedupeKey}|${j.dedupeScope}|${j.status}`)
        .sort()
    expect(shape(second.jobs)).toEqual(shape(first.jobs))
  })
})
