/**
 * One behavioural test per guard that could be deleted without failing the
 * suite (du-c7c). Each was watched failing with its guard removed.
 */
import type { Db } from 'mongodb'
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest'

import { DummyBackend } from '../src/backends/DummyBackend'
import type { IJobQueueBackend } from '../src/backends/IJobQueueBackend'
import { ImmediateBackend } from '../src/backends/ImmediateBackend'
import { MongoJobQueue, type MongoJobQueueOptions } from '../src/backends/MongoJobQueue'
import { createJobQueue, setGlobalBackend, withGlobalQueue } from '../src/JobQueue'
import { DedupeScopeConflictError } from '../src/types'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import { installSkewableClock, setClockSkew } from './skewedClock'
import { silentLogger } from './testLogger'

let db: Db
const open: MongoJobQueue[] = []

async function mongoQueue(options: Partial<MongoJobQueueOptions> = {}) {
  const queue = new MongoJobQueue({
    db,
    collectionName: uniqueCollectionName('guard_jobs'),
    logger: silentLogger,
    ...options,
  })
  await queue.startup()
  open.push(queue)
  return queue
}

beforeAll(async () => {
  ;({ db } = await getMongo())
})

afterEach(async () => {
  vi.restoreAllMocks()
  for (const queue of open.splice(0)) {
    await queue.shutdown()
    await queue.getCollection().drop().catch(() => {
      /* already gone */
    })
  }
})

afterAll(async () => {
  await closeMongo()
})

describe('MongoJobQueue guards', () => {
  it('offers no push subscription when change streams are off', async () => {
    const queue = await mongoQueue({ useChangeStreams: false })

    // A subscription that can never fire would move JobQueue to the 60s
    // safety-net poll.
    expect(queue.onJobAvailable(() => {})).toBeNull()
  })

  it('does not let coalesce latest rewrite a pending job of the other scope', async () => {
    const queue = await mongoQueue()
    const id = await queue.enqueue('sync', { v: 1 }, { dedupeKey: 'k' })

    await expect(
      queue.claimOrEnqueue('sync', { v: 2 }, {
        dedupeKey: 'k',
        dedupeScope: 'pending',
        coalesce: 'latest',
      }),
    ).rejects.toThrow(DedupeScopeConflictError)
    expect((await queue.findOne({ _id: id }))?.data).toEqual({ v: 1 })
  })

  it('reports lease-lost for a heartbeat on a finished job', async () => {
    const queue = await mongoQueue()
    await queue.enqueue('sync', {})
    const job = (await queue.claimNext('sync'))!
    await queue.complete(job.id, job.claimToken)

    // The token still matches: only the status says the lease is over.
    await expect(queue.heartbeat(job.id, job.claimToken)).resolves.toBe('lease-lost')
  })

  it('stamps a journal append with server time on a host whose clock is behind', async () => {
    const restoreClock = installSkewableClock()
    try {
      const collectionName = uniqueCollectionName('guard_skew_jobs')
      const reaper = await mongoQueue({ collectionName, clock: 'server' })
      setClockSkew(-10 * 60_000)
      const worker = await mongoQueue({ collectionName, clock: 'server' })
      await worker.enqueue('sync', {})
      const job = (await worker.claimNext('sync'))!
      await worker.appendStep(job.id, job.claimToken!, {
        seq: 0,
        name: 'step',
        result: 1,
        ts: new Date(),
      })

      setClockSkew(0)
      // The append renewed the lease a moment ago, so it is not stalled.
      await expect(reaper.recoverStuckJobs(60_000)).resolves.toBe(0)
    } finally {
      restoreClock()
    }
  })

  it('does not delete a dead letter that is retried during the cleanup sweep', async () => {
    const queue = await mongoQueue()
    const id = (await queue.enqueue('sync', {}))!
    const job = (await queue.claimNext('sync'))!
    await queue.failFatal(job.id, 'boom', job.claimToken)
    await new Promise((r) => setTimeout(r, 10))

    const collection = queue.getCollection()
    const deleteMany = collection.deleteMany.bind(collection)
    // Replay the job between the sweep's read and its delete.
    vi.spyOn(collection, 'deleteMany').mockImplementationOnce(async (...args) => {
      await expect(queue.retry(id)).resolves.toBe(true)
      return deleteMany(...args)
    })

    await expect(
      queue.cleanupOldJobs({ completedMaxAgeMs: 0, deadLetterMaxAgeMs: 0 }),
    ).resolves.toBe(0)
    expect((await queue.findOne({ _id: id }))?.status).toBe('pending')
  })

  /** The write applies, then the connection drops before the acknowledgement. */
  const loseNextAck = (queue: MongoJobQueue) => {
    const collection = queue.getCollection()
    const updateOne = collection.updateOne.bind(collection)
    vi.spyOn(collection, 'updateOne').mockImplementationOnce(async (...args) => {
      await updateOne(...args)
      throw new Error('connection reset before the acknowledgement')
    })
  }

  it.each(['fail', 'failFatal'] as const)(
    '%s() reports the terminal write whose acknowledgement was lost',
    async (write) => {
      const queue = await mongoQueue()
      await queue.enqueue('sync', {}, { maxAttempts: 1 })
      const job = (await queue.claimNext('sync'))!
      loseNextAck(queue)

      await expect(queue[write](job.id, 'boom', job.claimToken)).resolves.toEqual({
        status: 'failed-terminal',
      })
    },
  )

  it('claimNextByKey does not claim another type that holds the same key', async () => {
    const queue = await mongoQueue()
    await queue.enqueue('sync', {}, { dedupeKey: 'k' })

    await expect(queue.claimNextByKey('email', 'k')).resolves.toBeNull()
  })
})

describe('coalesce latest with only a pending follower', () => {
  const backends: [string, () => Promise<IJobQueueBackend>][] = [
    ['MongoJobQueue', () => mongoQueue()],
    ['DummyBackend', async () => new DummyBackend()],
    ['ImmediateBackend', async () => new ImmediateBackend()],
  ]

  it.each(backends)('%s replaces the payload and starts no run', async (_name, make) => {
    const backend = await make()
    const options = { dedupeKey: 'k', dedupeScope: 'pending' } as const
    const id = await backend.enqueue('sync', { v: 1 }, options)

    await expect(
      backend.claimOrEnqueue('sync', { v: 2 }, { ...options, coalesce: 'latest' }),
    ).resolves.toBeNull()

    const stats = await backend.getStats('sync')
    expect(stats).toMatchObject({ pending: 1, active: 0 })
    await expect(backend.claimNext('sync')).resolves.toMatchObject({ id, data: { v: 2 } })
  })
})

describe('withGlobalQueue', () => {
  it('restores the prior global options when the scope ends', async () => {
    setGlobalBackend(new DummyBackend(), {
      logger: silentLogger,
      visibilityTimeoutMs: 1111,
    })

    await withGlobalQueue(
      new DummyBackend(),
      { logger: silentLogger, visibilityTimeoutMs: 2222 },
      () => {},
    )

    expect(createJobQueue().visibilityTimeoutMs).toBe(1111)
  })
})
