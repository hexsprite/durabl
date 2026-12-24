/**
 * One bad document must not stop the reaper.
 *
 * Symptom (du-jn5): the sweep rethrew the first rejected recovery write. It
 * reads the oldest lease first, so the same document failed first on every
 * sweep and no later stuck job was ever recovered. A collection validator
 * stands in for whatever makes Mongo reject one document's update.
 */
import { MongoNetworkError, type Collection, type Db } from 'mongodb'
import { afterAll, afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { MongoJobQueue } from '../src/backends/MongoJobQueue'
import type { Logger } from '../src/logger'
import type { JobDoc } from '../src/types'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import { silentLogger } from './testLogger'

const VISIBILITY_MS = 300_000

describe('MongoJobQueue reaper isolation', () => {
  let db: Db
  let backend: MongoJobQueue
  let collection: Collection<JobDoc>
  let errors: unknown[]

  beforeEach(async () => {
    ;({ db } = await getMongo())
    errors = []
    const logger: Logger = {
      ...silentLogger,
      error: (details: unknown) => {
        errors.push(details)
      },
      child: () => logger,
    }
    backend = new MongoJobQueue({
      db,
      collectionName: uniqueCollectionName('reaper_isolation_jobs'),
      logger,
    })
    collection = backend.getCollection()
    await backend.startup()
  })

  afterEach(async () => {
    vi.restoreAllMocks()
    await backend.shutdown()
    await collection.drop()
  })

  afterAll(closeMongo)

  /** Seeds jobs with expired leases, the first one oldest. */
  async function seedStuck(count: number, maxAttempts = 3): Promise<string[]> {
    const ids: string[] = []
    for (let i = 0; i < count; i++) {
      const claim = await backend.claimOrEnqueue('stuck', { i }, { maxAttempts })
      ids.push(claim!.id)
      await collection.updateOne(
        { _id: claim!.id },
        { $set: { claimedAt: new Date(i) } },
      )
    }
    return ids
  }

  /** Makes Mongo reject any write that moves these jobs out of `active`. */
  async function rejectRecoveryOf(ids: string[]): Promise<void> {
    await db.command({
      collMod: collection.collectionName,
      validator: { $or: [{ _id: { $nin: ids } }, { status: 'active' }] },
    })
  }

  const statusOf = async (id: string) =>
    (await collection.findOne({ _id: id }))?.status

  it.each([
    { maxAttempts: 3, recovered: 'pending' },
    { maxAttempts: 1, recovered: 'failed' },
  ])(
    'recovers later jobs to $recovered when the oldest one is rejected',
    async ({ maxAttempts, recovered }) => {
      const [bad, good] = await seedStuck(2, maxAttempts)
      await rejectRecoveryOf([bad!])

      expect(await backend.recoverStuckJobs(VISIBILITY_MS)).toBe(1)
      expect(await statusOf(good!)).toBe(recovered)
      expect(await statusOf(bad!)).toBe('active')
      expect(errors).toEqual([expect.objectContaining({ jobId: bad })])
    },
  )

  it('rejects when every recovery write in the sweep fails', async () => {
    const ids = await seedStuck(3)
    await rejectRecoveryOf(ids)

    await expect(backend.recoverStuckJobs(VISIBILITY_MS)).rejects.toMatchObject(
      { code: 121 },
    )
    expect(errors).toHaveLength(3)
  })

  // Each write can wait out a full driver timeout while Mongo is unreachable,
  // so carrying on would hold one sweep open for hours.
  it('stops at once when the connection is lost', async () => {
    await seedStuck(3)
    const write = vi
      .spyOn(collection, 'updateOne')
      .mockRejectedValue(new MongoNetworkError('connection lost'))

    await expect(backend.recoverStuckJobs(VISIBILITY_MS)).rejects.toThrow(
      'connection lost',
    )
    expect(write).toHaveBeenCalledTimes(1)
  })
})
