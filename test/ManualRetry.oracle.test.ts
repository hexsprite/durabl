/**
 * A failed job can be manually replayed when its pending slot is free.
 * A requeued job reserves the same slots as any other pending job.
 * The model uses the documented active and pending slots. The driver uses
 * the public queue API on the same histories with all three backends.
 */
import assert from 'node:assert/strict'
import { isDeepStrictEqual } from 'node:util'

import { oracleProperty, pass, violation } from '@tanstack/oracles'
import * as fc from 'fast-check'
import { afterAll, beforeAll } from 'vitest'

import { DummyBackend, ImmediateBackend, JobQueue, MongoJobQueue } from '../src/index'
import type { DedupeScope, IJobQueueBackend } from '../src/index'
import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import { silentLogger } from './testLogger'

const kinds = ['MongoJobQueue', 'DummyBackend', 'ImmediateBackend'] as const
type Observe = (checkpoint: string, value: unknown) => void
const key = 'shared-resource'
const oldType = 'refresh'
const scopeArb = fc.constantFrom<DedupeScope>('pending', 'pending+active')
const priorityArb = fc.integer({ min: -3, max: 3 })
let mongo: MongoJobQueue

beforeAll(async () => {
  const { db } = await getMongo()
  mongo = new MongoJobQueue({
    db, collectionName: uniqueCollectionName('retry_oracle'), logger: silentLogger,
  })
  await mongo.startup()
})

afterAll(async () => {
  try {
    await mongo?.shutdown()
    await mongo?.getCollection().drop()
  } finally {
    await closeMongo()
  }
})

async function exercise(
  observe: Observe,
  run: (queue: JobQueue, backend: IJobQueueBackend) => Promise<unknown>,
) {
  for (const kind of kinds) {
    const backend = kind === 'MongoJobQueue'
      ? mongo
      : kind === 'DummyBackend' ? new DummyBackend() : new ImmediateBackend()
    const queue = new JobQueue(backend, silentLogger)
    try {
      observe(kind, await run(queue, backend))
    } catch (error) {
      observe(kind, { error: error instanceof Error ? error.name + ': ' + error.message : String(error) })
    } finally {
      if (kind === 'MongoJobQueue') await mongo.resetStorage()
      else await queue.shutdown()
    }
  }
}

function compare(
  observations: ReadonlyArray<{ checkpoint: string, value: unknown }>,
  expected: unknown,
  law: string,
) {
  const mismatches = kinds.flatMap((backend) => {
    const actual = observations.find((observation) => observation.checkpoint === backend)?.value
    return isDeepStrictEqual(actual, expected) ? [] : [{ backend, actual }]
  })
  if (mismatches.length === 0) return pass
  return violation('retry', 'the queue disagrees with the dedupe slots', law, {
    expected, actual: mismatches,
  })
}

async function seedFailed(queue: JobQueue, scope: DedupeScope, priority: number) {
  const original = await queue.claimOrEnqueue(oldType, { tag: 'original' }, {
    dedupeKey: key, dedupeScope: scope, priority, maxAttempts: 3,
  })
  assert.ok(original)
  assert.equal((await original.failFatal('first attempt failed')).status, 'failed-terminal')
  return original.id
}

const retryHistories = fc.record({
  scope: scopeArb,
  holder: fc.oneof(
    fc.constant(null),
    fc.record({
      scope: scopeArb,
      active: fc.boolean(),
      sameType: fc.boolean(),
    }),
  ),
  calls: fc.integer({ min: 1, max: 3 }),
  priority: priorityArb,
})

oracleProperty({
  id: 'manual-retry-admission',
  law: {
    statement: 'For every failed job, retry returns it to pending with attempt zero if its dedupe slot permits it. Otherwise it leaves the failed job alone. Repeating retry on that pending job returns false.',
    authority: 'IJobQueueBackend.retry, JobQueue.retry, and README Inline execution with coalescing.',
    limits: 'One original failed job, at most one live holder, sequential calls, non-empty keys, no injected storage errors.',
  },
  owns: [
    'src/backends/MongoJobQueue.ts#MongoJobQueue.retry',
    'src/backends/DummyBackend.ts#DummyBackend.retry',
    'src/backends/ImmediateBackend.ts#ImmediateBackend.retry',
  ],
  histories: {
    arbitrary: retryHistories,
    fixedSeeds: [27031, 41141],
    runs: 36,
    fixed: [
      {
        name: 'free key control',
        history: { scope: 'pending', holder: null, calls: 2, priority: 0 },
      },
      {
        name: 'retry behind an active run in pending scope',
        history: {
          scope: 'pending', holder: { scope: 'pending', active: true, sameType: true },
          calls: 2, priority: 0,
        },
      },
      {
        name: 'refuse retry while another scope holds the key',
        history: {
          scope: 'pending+active', holder: { scope: 'pending', active: false, sameType: false },
          calls: 1, priority: 0,
        },
      },
    ],
  },
  model: ({ scope, holder, calls, priority }) => {
    const canRetry = holder === null ||
      (scope === 'pending' && holder.scope === 'pending' && holder.active)
    return {
      replies: Array.from({ length: calls }, (_, index) => index === 0 && canRetry),
      state: canRetry ? 'pending' : 'failed',
      attempt: canRetry ? 0 : 1,
      priority,
      tag: 'original',
      listedFailed: !canRetry,
    }
  },
  driver: async ({ scope, holder, calls, priority }, observe) => {
    await exercise(observe, async (queue, backend) => {
      const id = await seedFailed(queue, scope, priority)
      if (holder) {
        const type = holder.sameType ? oldType : 'another-type'
        const options = { dedupeKey: key, dedupeScope: holder.scope }
        const rival = holder.active
          ? await queue.claimOrEnqueue(type, { tag: 'holder' }, options)
          : await queue.enqueue(type, { tag: 'holder' }, options)
        assert.ok(rival)
      }
      const replies: boolean[] = []
      for (let index = 0; index < calls; index++) replies.push(await queue.retry(id))
      const lookup = backend === mongo ? { _id: id } : { id }
      const job = await backend.findOne<{ tag: string }>(lookup)
      const failed = await queue.listFailed({ type: oldType })
      return {
        replies, state: job?.status, attempt: job?.attempt, priority: job?.priority,
        tag: job?.data.tag, listedFailed: failed.some((entry) => entry.id === id),
      }
    })
  },
  check: (_history, observations, expected) => compare(observations, expected, 'retry only when a slot is free'),
  calibrations: [{
    name: 'deny a retry on a free key',
    law: 'retry only when a slot is free',
    history: { fixed: 'free key control' },
    corrupt: (observations) => observations.map((observation) => ({
      ...observation, value: { ...(observation.value as object), replies: [false, false] },
    })),
  }],
})

const nextEnqueueHistories = fc.record({
  scope: scopeArb,
  contenderScope: scopeArb,
  sameKey: fc.boolean(),
  sameType: fc.boolean(),
  finalState: fc.constantFrom('pending' as const, 'active' as const, 'completed' as const),
  cycles: fc.integer({ min: 1, max: 3 }),
  priority: priorityArb,
})

oracleProperty({
  id: 'manual-retry-then-enqueue',
  law: {
    statement: 'For every successfully retried job, a later enqueue obeys the same dedupe-slot rules as if the retried job had originally entered the queue in its current state.',
    authority: 'IJobQueueBackend.retry returns the failed job to pending. README Inline execution with coalescing specifies the global key and active and pending slots.',
    limits: 'Sequential retries on a free key followed by one enqueue. No inline processors or injected storage errors.',
  },
  owns: [
    'src/backends/MongoJobQueue.ts#MongoJobQueue.retry',
    'src/backends/DummyBackend.ts#DummyBackend.retry',
    'src/backends/ImmediateBackend.ts#ImmediateBackend.retry',
    'src/backends/ImmediateBackend.ts#ImmediateBackend.enqueue',
  ],
  histories: {
    arbitrary: nextEnqueueHistories,
    fixedSeeds: [27031, 41141],
    runs: 36,
    fixed: [
      {
        name: 'unrelated key control',
        history: {
          scope: 'pending+active', contenderScope: 'pending+active', sameKey: false,
          sameType: false, finalState: 'pending', cycles: 1, priority: 0,
        },
      },
      {
        name: 'a retried job blocks a duplicate enqueue under the default scope',
        history: {
          scope: 'pending+active', contenderScope: 'pending+active', sameKey: true,
          sameType: false, finalState: 'pending', cycles: 1, priority: 0,
        },
      },
    ],
  },
  model: ({ scope, contenderScope, sameKey, finalState, cycles }) => {
    const occupiedKey = sameKey && finalState !== 'completed'
    const hasOtherScope = occupiedKey && scope !== contenderScope
    const occupiesPendingSlot = occupiedKey && (finalState === 'pending' || scope === 'pending+active')
    const admission = hasOtherScope ? 'scope-conflict' : occupiesPendingSlot ? 'duplicate' : 'added'
    return {
      replies: Array.from({ length: cycles }, () => true),
      admission,
      active: Number(finalState === 'active'),
      pending: Number(finalState === 'pending') + Number(admission === 'added'),
    }
  },
  driver: async ({ scope, contenderScope, sameKey, sameType, finalState, cycles, priority }, observe) => {
    await exercise(observe, async (queue, backend) => {
      const id = await seedFailed(queue, scope, priority)
      const replies: boolean[] = []
      for (let index = 0; index < cycles; index++) {
        const replayed = await queue.retry(id)
        replies.push(replayed)
        if (!replayed) return { replies }
        if (index < cycles - 1 || finalState !== 'pending') {
          const claim = await backend.claimNextByKey(oldType, key)
          assert.equal(claim?.id, id)
          assert.ok(claim)
          if (index < cycles - 1) await claim.failFatal('another failed attempt')
          else if (finalState === 'completed') await claim.complete()
        }
      }

      const options = { dedupeKey: sameKey ? key : 'another-key', dedupeScope: contenderScope }
      let admission: string
      try {
        const added = await queue.enqueue(sameType ? oldType : 'another-type', { tag: 'competitor' }, options)
        admission = added === null ? 'duplicate' : 'added'
      } catch (error) {
        if (!(error instanceof Error) || error.name !== 'DedupeScopeConflictError') throw error
        admission = 'scope-conflict'
      }
      const { active, pending } = await queue.getStats()
      return { replies, admission, active, pending }
    })
  },
  check: (_history, observations, expected) => compare(observations, expected, 'retry reserves dedupe slots'),
  calibrations: [{
    name: 'deny a later enqueue under an unrelated key',
    law: 'retry reserves dedupe slots',
    history: { fixed: 'unrelated key control' },
    corrupt: (observations) => observations.map((observation) => ({
      ...observation, value: { ...(observation.value as object), admission: 'duplicate' },
    })),
  }],
})
