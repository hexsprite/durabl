/**
 * Property-based model testing for the claim/dedupe/lease invariants (du-btm
 * Part A).
 *
 * Every existing suite asserts a scenario someone thought of. du-pz9 (one
 * contended dedupeKey stalling the whole processor) and du-cir (DummyBackend
 * ignoring runAt on claim) both lived in shipped code because nobody had
 * assembled that particular combination — nothing *failed*, the configuration
 * was simply untested. This generates the combinations instead.
 *
 * Runs against MongoJobQueue (the production path) and DummyBackend, so the
 * invariants are shown to be backend-agnostic rather than Mongo trivia.
 *
 * Each scenario also runs against a reference model (model/queueModel.ts), so a
 * lost job or a wrong claim fails, not only a broken invariant. The harness is
 * itself tested against broken backends in model/mutants.test.ts.
 *
 * Seeds are fixed by default so this is deterministic and fast enough for every
 * PR. Override with CHAOS_RUNS for a longer soak. A failure prints the seed,
 * the path and the shrunk scenario; replay it with CHAOS_SEED, CHAOS_PATH and
 * CHAOS_REPLAY_PATH (the `replayPath` in the report).
 */
import fc from 'fast-check'
import type { Collection, Db } from 'mongodb'
import { afterAll, afterEach, beforeEach, describe, expect, it } from 'vitest'

import { DummyBackend } from '../src/backends/DummyBackend'
import { MongoJobQueue } from '../src/backends/MongoJobQueue'
import type { JobDoc } from '../src/types'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import { activeKeys, checkInvariants, type ModelJob } from './model/queueModel'
import {
  DEFAULT_RUNS,
  DEFAULT_SEED,
  KEYS,
  runScenario,
  scenarioArb,
  TYPES,
  toModelJob,
} from './model/scenario'

const RUNS = Number(process.env.CHAOS_RUNS ?? DEFAULT_RUNS)
/**
 * Fixed seed so a failure is replayable and CI cannot go intermittently red for
 * reasons nobody can reproduce. Without it fast-check picks a new seed per run,
 * which turns a genuine finding into "flaky test" and gets the suite ignored.
 * Override with CHAOS_SEED to explore beyond this slice.
 */
const SEED = Number(process.env.CHAOS_SEED ?? DEFAULT_SEED)
const PATH = process.env.CHAOS_PATH
const scenarios = scenarioArb(process.env.CHAOS_REPLAY_PATH)
const FC_PARAMS = { numRuns: RUNS, seed: SEED, ...(PATH ? { path: PATH } : {}) }

describe('claim/dedupe invariants hold over generated scenarios', () => {
  let db: Db
  let collection: Collection<JobDoc>

  beforeEach(async () => {
    ;({ db } = await getMongo())
  })

  afterEach(async () => {
    await collection?.drop().catch(() => {
      /* already gone */
    })
  })

  afterAll(async () => {
    await closeMongo()
  })

  it('MongoJobQueue: no scenario disagrees with the model', async () => {
    // One collection for every run: building the indexes costs far more than
    // the scenario does.
    const backend = new MongoJobQueue({
      db,
      collectionName: uniqueCollectionName('prop_jobs'),
    })
    collection = backend.getCollection()
    await backend.startup()
    const readAll = async (): Promise<ModelJob[]> =>
      (await collection.find({}).toArray()).map(toModelJob)
    try {
      await fc.assert(
        fc.asyncProperty(scenarios, async (steps) => {
          await backend.resetStorage()
          await runScenario(backend, steps, readAll, { keepsReceipts: true })
        }),
        FC_PARAMS,
      )
    } finally {
      await backend.shutdown()
    }
  }, 120_000)

  it('DummyBackend: no scenario disagrees with the model', async () => {
    await fc.assert(
      fc.asyncProperty(scenarios, async (steps) => {
        const backend = new DummyBackend()
        const readAll = async (): Promise<ModelJob[]> =>
          [...TYPES.flatMap((t) => backend.getJobsByType(t))].map(toModelJob)
        await runScenario(backend, steps, readAll, { keepsReceipts: false })
      }),
      FC_PARAMS,
    )
  })
})

describe('claimable work is never withheld (the du-pz9 property)', () => {
  let db: Db
  let collection: Collection<JobDoc>

  beforeEach(async () => {
    ;({ db } = await getMongo())
  })

  afterEach(async () => {
    await collection?.drop().catch(() => {
      /* already gone */
    })
  })

  afterAll(async () => {
    await closeMongo()
  })

  it('serves a free key even when other keys are contended', async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.uniqueArray(fc.constantFrom(...KEYS), { minLength: 1, maxLength: 3 }),
        async (contended) => {
          const backend = new MongoJobQueue({
            db,
            collectionName: uniqueCollectionName('withheld_jobs'),
          })
          collection = backend.getCollection()
          await backend.startup()
          try {
            for (const key of contended) {
              await backend.claimOrEnqueue(
                'alpha',
                {},
                { dedupeKey: key, dedupeScope: 'pending' },
              )
              await backend.enqueue(
                'alpha',
                {},
                { dedupeKey: key, dedupeScope: 'pending' },
              )
            }
            await backend.enqueue(
              'alpha',
              { free: true },
              { dedupeKey: 'free-key', dedupeScope: 'pending' },
            )

            const claimed = await backend.claimNext<{ free?: boolean }>('alpha')
            // The free job is claimable by the documented rules, so a backend
            // that returns null here is withholding work.
            expect(claimed?.data.free).toBe(true)

            const jobs = (await collection.find({}).toArray()).map(toModelJob)
            expect(checkInvariants(jobs)).toEqual([])
            // Sanity: the contended keys really are held.
            expect(activeKeys(jobs).size).toBeGreaterThanOrEqual(
              contended.length,
            )
          } finally {
            await backend.shutdown()
            await collection.drop().catch(() => {
              /* already gone */
            })
          }
        },
      ),
      { numRuns: 10, seed: SEED },
    )
  }, 120_000)
})
