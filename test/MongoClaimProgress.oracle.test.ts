/**
 * The claim contract says a claim returns null when no job is available.
 * Given a generated queue, the expected answer is a due independent job
 * with the lowest priority number, or null when every pending job is held
 * or delayed. Equal-priority eligible jobs may be chosen in any order.
 * The fixed histories preserve the boundary found by the generated run.
 */
import assert from 'node:assert/strict'

import { oracleProperty, pass, violation } from '@tanstack/oracles'
import * as fc from 'fast-check'
import { afterAll, beforeAll } from 'vitest'

import { MongoJobQueue } from '../src/backends/MongoJobQueue'
import type { JobDoc } from '../src/types'
import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import { silentLogger } from './testLogger'

let backend: MongoJobQueue | undefined

beforeAll(async () => {
  const { db } = await getMongo()
  backend = new MongoJobQueue({
    db,
    collectionName: uniqueCollectionName('claim_oracle'),
    logger: silentLogger,
  })
  await backend.startup()
})

afterAll(async () => {
  try {
    await backend?.shutdown()
    await backend?.getCollection().drop()
  } finally {
    await closeMongo()
  }
})

const workload = fc.record({
  heldKeys: fc.integer({ min: 0, max: 64 }),
  // Disjoint priority bands permit either relative order without timestamp ties.
  followerPriority: fc.constantFrom(0, -2, 2, -4, 4),
  independent: fc.array(fc.record({
    priority: fc.constantFrom(1, -1, 3, -3, 5),
    delayed: fc.boolean(),
  }), { minLength: 1, maxLength: 4 }),
})

oracleProperty({
  id: 'mongo-claim-progress',
  law: {
    statement: 'For every queue with due independent work, claimNext returns a job at the best eligible priority. With no eligible work it returns null.',
    authority: 'IJobQueueBackend.claimNext and README, Features (Atomic claim and Delayed and prioritized scheduling).',
    limits: 'One job type, a stable group of held keys, one snapshot claim, and an isolated collection.',
  },
  owns: ['src/backends/MongoJobQueue.ts#MongoJobQueue.claimNext'],
  histories: {
    arbitrary: workload,
    fixedSeeds: [41001, 59629],
    runs: 36,
    fixed: [
      {
        name: 'claim at the original skip limit',
        history: { heldKeys: 20, followerPriority: 0, independent: [{ priority: 1, delayed: false }] },
      },
      {
        name: 'claim beyond the original skip limit',
        history: { heldKeys: 21, followerPriority: 0, independent: [{ priority: 1, delayed: false }] },
      },
      {
        name: 'yield when only held and delayed work remains',
        history: { heldKeys: 21, followerPriority: 0, independent: [{ priority: 1, delayed: true }] },
      },
    ],
  },
  // Compute the expected winners using only the planned jobs.
  model: ({ independent }) => {
    const eligible = independent
      .map((job, index) => ({ ...job, name: 'independent-' + index }))
      .filter((job) => !job.delayed)
    const bestPriority = Math.min(...eligible.map((job) => job.priority))
    return eligible.filter((job) => job.priority === bestPriority).map((job) => job.name)
  },
  driver: async ({ heldKeys, followerPriority, independent }, observe) => {
    const queue = backend
    assert.ok(queue)
    try {
      // Load a legal, stable queue in one write before exercising the real
      // claim path. Setting up each holder through the API would add several
      // round trips per key to every generated case and mutant.
      const now = new Date()
      const pending = {
        type: 'sync', status: 'pending' as const, attempt: 0, maxAttempts: 3,
        runAt: now, createdAt: now, logs: [],
      }
      const jobs: JobDoc<{ name: string }>[] = independent.map((job, index) => {
        const name = 'independent-' + index
        return {
          ...pending, _id: name, data: { name }, priority: job.priority,
          runAt: job.delayed ? new Date(now.getTime() + 24 * 60 * 60 * 1000) : now,
        }
      })
      for (let index = 0; index < heldKeys; index++) {
        const key = 'held-' + index
        const name = 'follower-' + index
        const shared = {
          ...pending, dedupeKey: key, dedupeScope: 'pending' as const, priority: followerPriority,
        }
        jobs.push(
          {
            ...shared, _id: key, data: { name: key }, status: 'active',
            attempt: 1, claimedAt: now, claimToken: key,
          },
          { ...shared, _id: name, data: { name } },
        )
      }
      await queue.getCollection().insertMany(jobs)
      const claimed = await queue.claimNext<{ name: string }>('sync')
      observe('claim', claimed?.data.name ?? null)
    } finally {
      await queue.resetStorage()
    }
  },
  check: (_workload, observations, winners) => {
    const actual = observations.find(({ checkpoint }) => checkpoint === 'claim')?.value
    if (
      (winners.length === 0 && actual === null) ||
      (typeof actual === 'string' && winners.includes(actual))
    ) return pass
    return violation('claim', 'the claim disagrees with the due unblocked jobs', 'claim available work', {
      actual,
      expected: winners.length === 0 ? null : winners,
    })
  },
  calibrations: [{
    name: 'report no job while a due job is available',
    law: 'claim available work',
    history: { fixed: 'claim at the original skip limit' },
    corrupt: (observations) => observations.map((observation) => ({ ...observation, value: null })),
  }],
})
