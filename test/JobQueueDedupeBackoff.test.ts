/**
 * Regression coverage for the JobQueue half of du-pz9.
 *
 * The bug lived in `MongoJobQueue.claimNext` (it let a dedupe-index E11000
 * escape) but the DAMAGE was done here: `claimAndProcess` catches any throw from
 * `claimNext` and applies exponential backoff to the ProcessorState, which is
 * keyed on job TYPE. So contention on a single dedupeKey escalated the poll
 * delay toward 60s for every key of that type.
 *
 * The backend-level fix is covered in MongoJobQueueDedupeClaim.test.ts. These
 * tests pin it at this layer: a contended key does not stall the processor, and
 * genuine backend failures still back off.
 */
import { describe, expect, it, vi } from 'vitest'

import type { IJobQueueBackend } from '../src/backends/IJobQueueBackend'
import { MongoJobQueue } from '../src/backends/MongoJobQueue'
import { JobQueue } from '../src/JobQueue'
import type { JobHandle, QueueStats } from '../src/types'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import { waitUntil } from './waitUntil'

/**
 * Read the private backoff for a processor. Kept in one helper so a rename of
 * `processors`/`backoffMs` fails from a single line rather than several.
 */
function getBackoff(q: JobQueue, type: string): number | undefined {
  return (
    q as unknown as { processors: Map<string, { backoffMs: number }> }
  ).processors.get(type)?.backoffMs
}

function makeBackend(
  claimNext: IJobQueueBackend['claimNext'],
): IJobQueueBackend {
  return {
    enqueue: vi.fn().mockResolvedValue('id'),
    claimOrEnqueue: vi.fn().mockResolvedValue(null as JobHandle | null),
    claimNext,
    complete: vi.fn().mockResolvedValue('applied'),
    fail: vi.fn().mockResolvedValue('applied'),
    failFatal: vi.fn().mockResolvedValue('applied'),
    log: vi.fn().mockResolvedValue(undefined),
    heartbeat: vi.fn().mockResolvedValue('applied'),
    getStats: vi.fn().mockResolvedValue({
      pending: 0,
      active: 0,
      completed: 0,
      failed: 0,
    } as QueueStats),
    findOne: vi.fn().mockResolvedValue(null),
    startup: vi.fn().mockResolvedValue(undefined),
    shutdown: vi.fn().mockResolvedValue(undefined),
    resetStorage: vi.fn().mockResolvedValue(undefined),
  } as unknown as IJobQueueBackend
}

const silent = {
  child: () => silent,
  debug: () => {},
  info: () => {},
  warn: () => {},
  error: () => {},
}

describe('JobQueue: dedupe contention must not trip processor backoff', () => {
  it('runs a free key while another key is contended', async () => {
    const { db } = await getMongo()
    const backend = new MongoJobQueue({
      db,
      collectionName: uniqueCollectionName('backoff_jobs'),
    })
    await backend.startup()
    // An active run with a queued follower: claiming the follower collides
    // with the dedupe index, and it sorts ahead of the free job.
    const contended = { dedupeKey: 'busy', dedupeScope: 'pending' } as const
    await backend.claimOrEnqueue('sync', {}, contended)
    await backend.enqueue('sync', { key: 'busy' }, contended)
    await backend.enqueue('sync', { key: 'free' }, { dedupeKey: 'free' })

    const ran: string[] = []
    const queue = new JobQueue(backend, silent)
    queue.process<{ key: string }>(
      'sync',
      async (job) => void ran.push(job.data.key),
      { pollInterval: 10 },
    )

    try {
      await waitUntil(() => ran.length > 0, 10_000)
      expect(ran).toEqual(['free'])
    } finally {
      await queue.shutdown(100)
      await backend.getCollection().drop()
      await closeMongo()
    }
  })

  it('does back off when claimNext fails for a real reason', async () => {
    // The inverse guarantee: swallowing dedupe contention must not have made
    // the queue blind to genuine backend failure.
    const claimNext = vi
      .fn()
      .mockRejectedValue(new Error('connection reset by peer'))
    const queue = new JobQueue(makeBackend(claimNext), silent)

    queue.process('sync', async () => {}, { pollInterval: 10 })
    await new Promise((r) => setTimeout(r, 60))

    expect(getBackoff(queue, 'sync')).toBeGreaterThan(0)
    await queue.shutdown(100)
  })
})
