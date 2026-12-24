import {
  afterAll,
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from 'vitest'

import { DummyBackend } from '../src/backends/DummyBackend'
import { ImmediateBackend } from '../src/backends/ImmediateBackend'
import type { IJobQueueBackend } from '../src/backends/IJobQueueBackend'
import { MongoJobQueue } from '../src/backends/MongoJobQueue'
import type { EnqueueOptions, Job, JobStatus, StepRecord } from '../src/types'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'

interface BackendFixture {
  name: string
  inline: boolean
  mongoIdField: boolean
  make(): Promise<IJobQueueBackend>
  /** The stored claim token. No read API exposes it, by design. */
  storedToken(backend: IJobQueueBackend, id: string): Promise<unknown>
  /** Hand-edit a stored job, as an operator could in the database. */
  editMaxAttempts(
    backend: IJobQueueBackend,
    id: string,
    maxAttempts: number,
  ): Promise<void>
  dispose(backend: IJobQueueBackend): Promise<void>
}

function immediateJob(backend: IJobQueueBackend, id: string): Job {
  const { jobs } = backend as unknown as { jobs: Map<string, Job> }
  return jobs.get(id)!
}

function dummyJob(backend: IJobQueueBackend, id: string) {
  return (backend as DummyBackend).jobs.find((job) => job.id === id)!
}

const fixtures: BackendFixture[] = [
  {
    name: 'DummyBackend',
    inline: false,
    mongoIdField: false,
    make: async () => new DummyBackend(),
    storedToken: async (backend, id) => dummyJob(backend, id).claimToken,
    editMaxAttempts: async (backend, id, maxAttempts) => {
      dummyJob(backend, id).maxAttempts = maxAttempts
    },
    dispose: async (backend) => {
      await backend.resetStorage()
      await backend.shutdown()
    },
  },
  {
    name: 'ImmediateBackend',
    inline: true,
    mongoIdField: false,
    make: async () => new ImmediateBackend(),
    storedToken: async (backend, id) => immediateJob(backend, id).claimToken,
    editMaxAttempts: async (backend, id, maxAttempts) => {
      immediateJob(backend, id).maxAttempts = maxAttempts
    },
    dispose: async (backend) => {
      await backend.resetStorage()
      await backend.shutdown()
    },
  },
  {
    name: 'MongoJobQueue',
    inline: false,
    mongoIdField: true,
    make: async () => {
      const { db } = await getMongo()
      const backend = new MongoJobQueue({
        db,
        collectionName: uniqueCollectionName('contract'),
      })
      await backend.startup()
      return backend
    },
    storedToken: async (backend, id) =>
      (await (backend as MongoJobQueue).getCollection().findOne({ _id: id }))
        ?.claimToken,
    editMaxAttempts: async (backend, id, maxAttempts) => {
      await (backend as MongoJobQueue)
        .getCollection()
        .updateOne({ _id: id }, { $set: { maxAttempts } })
    },
    dispose: async (backend) => {
      await backend.shutdown()
      await (backend as MongoJobQueue)
        .getCollection()
        .drop()
        .catch(() => undefined)
    },
  },
]

function requireId(id: string | null): string {
  if (id === null) throw new Error('expected enqueue to create a job')
  return id
}

describe.each(fixtures)('backend contract: $name', (fixture) => {
  let backend: IJobQueueBackend

  beforeEach(async () => {
    backend = await fixture.make()
  })

  afterEach(async () => {
    vi.useRealTimers()
    await fixture.dispose(backend)
  })

  async function readJob<T = unknown>(id: string): Promise<Job<T>> {
    const query = fixture.mongoIdField ? { _id: id } : { id }
    const job = await backend.findOne<T>(query)
    if (!job) throw new Error(`expected job ${id} to exist`)
    return job
  }

  async function enqueueJob(
    type: string,
    data: unknown = {},
    options: EnqueueOptions = {},
  ): Promise<string> {
    return requireId(await backend.enqueue(type, data, options))
  }

  async function claimJob(type: string): Promise<Job> {
    const job = await backend.claimNext(type)
    if (!job) throw new Error(`expected a pending ${type} job to be claimed`)
    return job
  }

  function requireClaimToken(job: Job | null): string {
    if (!job?.claimToken) throw new Error('expected a live claim token')
    return job.claimToken
  }

  // Regression: DummyBackend.findOne used createdAt for runAt, hiding the
  // stored schedule from callers and retry-spacing assertions.
  it('findOne reports the stored runAt', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-01-02T03:04:05.000Z')
    vi.setSystemTime(now)
    const id = requireId(
      await backend.enqueue('projection', {}, { delay: 2_000 }),
    )

    const found = await readJob(id)
    const expectedDelay = fixture.inline ? 0 : 2_000
    expect(found.runAt).toEqual(new Date(now.getTime() + expectedDelay))
  })

  // Regression: DummyBackend.findOne omitted claimedAt, so lease-renewal
  // behavior could not be observed through the public job view.
  it('findOne reports the current claimedAt', async () => {
    const claimed = await backend.claimOrEnqueue('projection', {})
    expect(claimed).not.toBeNull()

    const found = await readJob(claimed!.id)
    expect(found.claimedAt).toEqual(claimed!.claimedAt)
  })

  // Regression: DummyBackend claimed insertion order, ignoring Mongo's
  // ascending-priority claim contract.
  it('claims due jobs by ascending priority', async () => {
    async function seedPending(priority: number): Promise<string> {
      const claim = await backend.claimOrEnqueue('priority', { priority }, {
        priority,
      })
      if (!claim) throw new Error('expected claimOrEnqueue to create a job')
      expect(await backend.release(claim.id, claim.claimToken)).toEqual({
        status: 'released',
      })
      return claim.id
    }

    await seedPending(5)
    const highestPriorityId = await seedPending(1)
    await seedPending(5)

    const claimed = await backend.claimNext('priority')
    expect(claimed?.id).toBe(highestPriorityId)
  })

  // Regression: in-memory failures made retries immediately claimable instead
  // of honoring the job's persisted retry spacing.
  it('spaces a scheduled retry by its fixed backoff', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-02-03T04:05:06.000Z')
    vi.setSystemTime(now)
    const options = {
      maxAttempts: 3,
      backoff: 'fixed' as const,
      backoffDelay: 5_000,
      backoffMaxDelay: 5_000,
    }
    const claimed = await backend.claimOrEnqueue('retry', {}, options)
    expect(claimed).not.toBeNull()

    expect(
      await backend.fail(claimed!.id, 'transient', claimed!.claimToken),
    ).toEqual({ status: 'retry-scheduled' })
    const retried = await readJob(claimed!.id)

    expect(retried.runAt).toEqual(new Date(now.getTime() + 5_000))
    expect(await backend.claimNext('retry')).toBeNull()
  })

  // Regression: memory journal appends did not renew the active run's lease.
  it('extends claimedAt after a fenced journal append', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-03-04T05:06:07.000Z')
    vi.setSystemTime(now)
    const claimed = await backend.claimOrEnqueue('journal', {})
    expect(claimed).not.toBeNull()
    const before = await readJob(claimed!.id)
    const token = requireClaimToken(claimed)
    const record: StepRecord = {
      seq: 0,
      name: 'saved result',
      result: { value: 42 },
      ts: now,
    }
    vi.setSystemTime(new Date(now.getTime() + 1_000))

    if (!backend.appendStep) throw new Error('journal append is required')
    expect(
      await backend.appendStep(claimed!.id, token, record),
    ).toEqual({ status: 'appended' })
    const after = await readJob(claimed!.id)

    expect(after.claimedAt!.getTime()).toBeGreaterThan(
      before.claimedAt!.getTime(),
    )
  })

  it('claims same-priority jobs by earliest runAt, not insertion order', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-04-05T06:07:08.000Z')
    vi.setSystemTime(now)
    const insertedFirst = await backend.claimOrEnqueue('runAt-order', {})
    const dueFirst = await backend.claimOrEnqueue('runAt-order', {})
    expect(insertedFirst).not.toBeNull()
    expect(dueFirst).not.toBeNull()

    vi.setSystemTime(new Date(now.getTime() + 1_000))
    expect(
      await backend.release(dueFirst!.id, dueFirst!.claimToken),
    ).toEqual({ status: 'released' })
    vi.setSystemTime(new Date(now.getTime() + 2_000))
    expect(
      await backend.release(insertedFirst!.id, insertedFirst!.claimToken),
    ).toEqual({ status: 'released' })

    expect((await claimJob('runAt-order')).id).toBe(dueFirst!.id)
  })

  // ImmediateBackend intentionally ignores delay; the other adapters enforce it.
  it('withholds delayed jobs until due, except for documented inline execution', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-05-06T07:08:09.000Z')
    vi.setSystemTime(now)
    const id = await enqueueJob('delayed', {}, { delay: 5_000 })

    if (fixture.inline) {
      expect((await readJob(id)).runAt).toEqual(now)
      expect((await claimJob('delayed')).id).toBe(id)
      return
    }

    expect(await backend.claimNext('delayed')).toBeNull()
    vi.setSystemTime(new Date(now.getTime() + 5_000))
    expect((await claimJob('delayed')).id).toBe(id)
  })

  it('returns null when no pending work exists', async () => {
    expect(await backend.claimNext('empty')).toBeNull()
  })

  it('completes an active run with its claim token', async () => {
    const id = await enqueueJob('complete', {})
    const claim = await claimJob('complete')

    expect(await backend.complete(id, requireClaimToken(claim))).toEqual({
      status: 'completed',
    })
    expect((await readJob(id)).status).toBe('completed')
  })

  it('rejects a stale completion without changing the active run', async () => {
    const id = await enqueueJob('stale-complete', {})
    const claim = await claimJob('stale-complete')
    const token = requireClaimToken(claim)

    expect(await backend.complete(id, `${token}:stale`)).toEqual({
      status: 'lease-lost',
    })
    expect((await readJob(id)).status).toBe('active')
    expect((await backend.getStats('stale-complete')).active).toBe(1)
    expect(await backend.complete(id, token)).toEqual({ status: 'completed' })
  })

  it('marks exhausted retries as terminal failures', async () => {
    const claim = await backend.claimOrEnqueue(
      'exhausted',
      {},
      { maxAttempts: 1 },
    )
    expect(claim).not.toBeNull()

    expect(
      await backend.fail(claim!.id, 'exhausted', claim!.claimToken),
    ).toEqual({ status: 'failed-terminal' })
    expect(
      (await backend.listFailed({ failureKind: 'retries-exhausted' })).map(
        (job) => job.id,
      ),
    ).toEqual([claim!.id])
  })

  it('marks fatal failures with the fatal failure kind', async () => {
    const claim = await backend.claimOrEnqueue('fatal', {})
    expect(claim).not.toBeNull()

    expect(
      await backend.failFatal(claim!.id, 'poison', claim!.claimToken),
    ).toEqual({ status: 'failed-terminal' })
    expect(
      (await backend.listFailed({ failureKind: 'fatal' })).map(
        (job) => job.id,
      ),
    ).toEqual([claim!.id])
  })

  // du-v3l: release gives back the attempt its claim counted, so a graceful
  // shutdown never spends a retry.
  it('releases an active run and gives back the attempt its claim counted', async () => {
    const id = await enqueueJob('release', {})
    const claim = await claimJob('release')
    expect(claim.attempt).toBe(1)

    expect(await backend.release(id, requireClaimToken(claim))).toEqual({
      status: 'released',
    })
    expect(await readJob(id)).toMatchObject({ status: 'pending', attempt: 0 })
    expect((await claimJob('release')).attempt).toBe(1)
  })

  // du-v3l: only the released claim is given back; a real failure stays spent.
  it('release after a failed attempt keeps the failure counted', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-03-04T05:06:07.000Z')
    vi.setSystemTime(now)
    const id = await enqueueJob(
      'release-after-fail',
      {},
      { maxAttempts: 3, backoff: 'fixed', backoffDelay: 1_000 },
    )
    const first = await claimJob('release-after-fail')
    expect(
      await backend.fail(id, 'transient', requireClaimToken(first)),
    ).toEqual({ status: 'retry-scheduled' })
    vi.setSystemTime(new Date(now.getTime() + 2_000))
    const second = await claimJob('release-after-fail')
    expect(second.attempt).toBe(2)

    expect(await backend.release(id, requireClaimToken(second))).toEqual({
      status: 'released',
    })
    expect(await readJob(id)).toMatchObject({ status: 'pending', attempt: 1 })
  })

  // du-v3l: a claim never hands out a job with no attempts left. maxAttempts 0
  // stands in for a legacy or hand-edited document with a spent budget.
  it('fails a spent pending job as retries-exhausted and claims the next due job', async () => {
    const spent = await enqueueJob(
      'spent',
      { n: 1 },
      { maxAttempts: 0, dedupeKey: 'spent-key' },
    )
    const next = await enqueueJob('spent', { n: 2 })

    const claim = await claimJob('spent')
    expect(claim.id).toBe(next)
    expect(await readJob(spent)).toMatchObject({ status: 'failed' })
    expect(
      (await backend.listFailed({ failureKind: 'retries-exhausted' })).map(
        (job) => job.id,
      ),
    ).toEqual([spent])
    // The failed job frees its dedupe slot.
    expect(
      await backend.enqueue('spent', { n: 3 }, { dedupeKey: 'spent-key' }),
    ).not.toBeNull()
  })

  it('returns null when the only due job is spent', async () => {
    const spent = await enqueueJob('spent-only', {}, { maxAttempts: 0 })
    expect(await backend.claimNext('spent-only')).toBeNull()
    expect((await readJob(spent)).status).toBe('failed')
  })

  // du-ajw: cleanupOldJobs(number) ages every terminal state alike; the object
  // form keeps dead letters unless deadLetterMaxAgeMs is set. Live work is
  // never deleted.
  async function seedRetention(): Promise<{
    completed: string
    failed: string
    pending: string
    active: string
  }> {
    const done = await backend.claimOrEnqueue('retention-done', {})
    await backend.complete(done!.id, done!.claimToken)
    const dead = await backend.claimOrEnqueue(
      'retention-dead',
      {},
      { maxAttempts: 1 },
    )
    await backend.fail(dead!.id, 'boom', dead!.claimToken)
    const pending = await enqueueJob('retention-pending', {})
    const live = await backend.claimOrEnqueue('retention-active', {})
    return {
      completed: done!.id,
      failed: dead!.id,
      pending,
      active: live!.id,
    }
  }

  async function exists(id: string): Promise<boolean> {
    const query = fixture.mongoIdField ? { _id: id } : { id }
    return (await backend.findOne(query)) !== null
  }

  it('cleanupOldJobs(number) deletes old completed and failed jobs only', async () => {
    if (!backend.cleanupOldJobs) throw new Error('cleanupOldJobs is required')
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-04-05T06:07:08.000Z')
    vi.setSystemTime(now)
    const ids = await seedRetention()
    vi.setSystemTime(new Date(now.getTime() + 60_000))

    expect(await backend.cleanupOldJobs(120_000)).toBe(0)
    expect(await backend.cleanupOldJobs(30_000)).toBe(2)
    expect(await exists(ids.completed)).toBe(false)
    expect(await exists(ids.failed)).toBe(false)
    expect(await exists(ids.pending)).toBe(true)
    expect(await exists(ids.active)).toBe(true)
  })

  it('cleanupOldJobs({...}) keeps dead letters unless deadLetterMaxAgeMs is set', async () => {
    if (!backend.cleanupOldJobs) throw new Error('cleanupOldJobs is required')
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-04-05T06:07:08.000Z')
    vi.setSystemTime(now)
    const ids = await seedRetention()
    vi.setSystemTime(new Date(now.getTime() + 60_000))

    expect(await backend.cleanupOldJobs({ completedMaxAgeMs: 30_000 })).toBe(1)
    expect(await exists(ids.completed)).toBe(false)
    expect(await exists(ids.failed)).toBe(true)

    expect(
      await backend.cleanupOldJobs({
        completedMaxAgeMs: 30_000,
        deadLetterMaxAgeMs: 30_000,
      }),
    ).toBe(1)
    expect(await exists(ids.failed)).toBe(false)
    expect(await exists(ids.pending)).toBe(true)
    expect(await exists(ids.active)).toBe(true)
  })

  it('blocks duplicates under pending+active dedupe scope', async () => {
    const options = { dedupeKey: 'one-live-run' }
    const id = await enqueueJob('dedupe-default', {}, options)

    expect(await backend.enqueue('dedupe-default', {}, options)).toBeNull()
    const claim = await claimJob('dedupe-default')
    expect(claim.id).toBe(id)
    expect(await backend.enqueue('dedupe-default', {}, options)).toBeNull()
  })

  it('allows one pending follower behind an active run in pending scope', async () => {
    const options = {
      dedupeKey: 'one-pending-follower',
      dedupeScope: 'pending' as const,
    }
    const active = await backend.claimOrEnqueue('follower', {}, options)
    expect(active).not.toBeNull()

    expect(await backend.claimOrEnqueue('follower', {}, options)).toBeNull()
    expect(await backend.claimOrEnqueue('follower', {}, options)).toBeNull()
    expect(await backend.getStats('follower')).toMatchObject({
      active: 1,
      pending: 1,
    })
  })

  // Regression: ImmediateBackend treated an active pending-scope reservation
  // as occupied pending capacity, rejecting the follower allowed by the API.
  it('enqueue accepts one pending-scope follower behind a claimNext run', async () => {
    const options = {
      dedupeKey: 'enqueue-follower',
      dedupeScope: 'pending' as const,
    }
    const predecessorId = await enqueueJob('enqueue-follower', {}, options)
    const predecessor = await claimJob('enqueue-follower')
    const followerId = await enqueueJob('enqueue-follower', {}, options)

    expect(await backend.enqueue('enqueue-follower', {}, options)).toBeNull()
    expect(await backend.claimNext('enqueue-follower')).toBeNull()
    expect(await backend.complete(
      predecessorId,
      requireClaimToken(predecessor),
    )).toEqual({ status: 'completed' })
    expect((await claimJob('enqueue-follower')).id).toBe(followerId)
  })

  it('reports outstanding work while pending or active, then clears it', async () => {
    const options = { dedupeKey: 'outstanding' }
    const id = await enqueueJob('outstanding', {}, options)

    expect(await backend.hasOutstanding('outstanding', 'outstanding')).toBe(
      true,
    )
    const claim = await claimJob('outstanding')
    expect(await backend.hasOutstanding('outstanding', 'outstanding')).toBe(
      true,
    )
    await backend.complete(id, requireClaimToken(claim))
    expect(await backend.hasOutstanding('outstanding', 'outstanding')).toBe(
      false,
    )
  })

  it('lists failed jobs newest first and applies the limit', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-06-07T08:09:10.000Z')
    vi.setSystemTime(now)
    const older = await backend.claimOrEnqueue('dead-letter', {})
    expect(older).not.toBeNull()
    await backend.failFatal(older!.id, 'older', older!.claimToken)

    vi.setSystemTime(new Date(now.getTime() + 1_000))
    const newer = await backend.claimOrEnqueue('dead-letter', {})
    expect(newer).not.toBeNull()
    await backend.failFatal(newer!.id, 'newer', newer!.claimToken)

    expect((await backend.listFailed({ limit: 1 })).map((job) => job.id)).toEqual([
      newer!.id,
    ])
  })

  it('replays a failed job to pending with its attempt reset', async () => {
    const claim = await backend.claimOrEnqueue('replay', {})
    expect(claim).not.toBeNull()
    await backend.failFatal(claim!.id, 'replay me', claim!.claimToken)

    expect(await backend.retry(claim!.id)).toBe(true)
    expect(await readJob(claim!.id)).toMatchObject({ status: 'pending', attempt: 0 })
    expect(await backend.listFailed({ type: 'replay' })).toEqual([])
  })

  it('refuses to replay an active run', async () => {
    const claim = await backend.claimOrEnqueue('active-replay', {})
    expect(claim).not.toBeNull()

    expect(await backend.retry(claim!.id)).toBe(false)
    expect((await backend.getStats('active-replay')).active).toBe(1)
  })

  it('counts pending, active, completed, and failed jobs', async () => {
    await enqueueJob('count-pending')
    await enqueueJob('count-active')
    await claimJob('count-active')
    await enqueueJob('count-completed')
    const completed = await claimJob('count-completed')
    await backend.complete(completed.id, requireClaimToken(completed))
    await enqueueJob('count-failed')
    const failed = await claimJob('count-failed')
    await backend.failFatal(failed.id, 'fatal', requireClaimToken(failed))

    expect(await backend.getStats()).toMatchObject({
      pending: 1,
      active: 1,
      completed: 1,
      failed: 1,
      superseded: 0,
      failedByKind: { fatal: 1 },
    })
  })

  it('reports the age of an overdue pending backlog', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-07-08T09:10:11.000Z')
    vi.setSystemTime(now)
    await enqueueJob('backlog')
    vi.setSystemTime(new Date(now.getTime() + 3_000))

    expect((await backend.getStats('backlog')).oldestPendingLagMs).toBe(3_000)
  })

  // Regression: ImmediateBackend left a no-processor job active forever.
  it('leaves a no-processor enqueue pending at attempt zero and claimable', async () => {
    const id = await enqueueJob('no-processor')

    expect(await readJob(id)).toMatchObject({ status: 'pending', attempt: 0 })
    expect(await backend.getStats('no-processor')).toMatchObject({
      pending: 1,
      active: 0,
    })
    expect((await claimJob('no-processor')).id).toBe(id)
  })

  it('keeps a no-processor enqueue reserved against duplicate work', async () => {
    const options = { dedupeKey: 'unhandled-reservation' }
    const id = await enqueueJob('no-processor-dedupe', {}, options)

    expect(await backend.enqueue('no-processor-dedupe', {}, options)).toBeNull()
    expect((await readJob(id)).status).toBe('pending')
  })

  it('rejects a stale journal append without changing the active run', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-08-09T10:11:12.000Z')
    vi.setSystemTime(now)
    const claim = await backend.claimOrEnqueue('stale-journal', {})
    expect(claim).not.toBeNull()
    const before = await readJob(claim!.id)
    const token = requireClaimToken(claim)
    vi.setSystemTime(new Date(now.getTime() + 1_000))

    if (!backend.appendStep || !backend.readSteps) {
      throw new Error('journal methods are required')
    }
    expect(
      await backend.appendStep(
        claim!.id,
        `${token}:stale`,
        { seq: 0, name: 'stale', result: 'rejected', ts: new Date() },
      ),
    ).toEqual({ status: 'lease-lost' })
    expect(await backend.readSteps(claim!.id)).toEqual([])
    expect(await readJob(claim!.id)).toMatchObject({
      status: 'active',
      claimedAt: before.claimedAt,
    })
  })

  // Mongo returns the original record for a same-sequence append and does not
  // renew the lease again; the in-memory adapters must keep that replay exact.
  it('returns the stored record for an idempotent journal append', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-09-10T11:12:13.000Z')
    vi.setSystemTime(now)
    const claim = await backend.claimOrEnqueue('journal-replay', {})
    expect(claim).not.toBeNull()
    const token = requireClaimToken(claim)
    const original: StepRecord = {
      seq: 0,
      name: 'saved result',
      result: { value: 42 },
      ts: now,
    }
    if (!backend.appendStep) throw new Error('journal append is required')
    expect(
      await backend.appendStep(claim!.id, token, original),
    ).toEqual({ status: 'appended' })
    const afterFirst = await readJob(claim!.id)

    vi.setSystemTime(new Date(now.getTime() + 5_000))
    expect(
      await backend.appendStep(claim!.id, token, {
        ...original,
        result: { value: 'replacement' },
        ts: new Date(now.getTime() + 5_000),
      }),
    ).toEqual({ status: 'already-recorded', existing: original })
    expect(await readJob(claim!.id)).toMatchObject({
      claimedAt: afterFirst.claimedAt,
    })
  })

  it('renews claimedAt on a fenced heartbeat', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date('2026-10-11T12:13:14.000Z')
    vi.setSystemTime(now)
    const claim = await backend.claimOrEnqueue('heartbeat', {})
    expect(claim).not.toBeNull()
    const before = await readJob(claim!.id)
    const token = requireClaimToken(claim)
    vi.setSystemTime(new Date(now.getTime() + 1_000))

    if (!backend.heartbeatClaimed) {
      throw new Error('claimed heartbeat is required')
    }
    expect(
      await backend.heartbeatClaimed(claim!.id, token),
    ).toBe('heartbeated')
    expect((await readJob(claim!.id)).claimedAt!.getTime()).toBeGreaterThan(
      before.claimedAt!.getTime(),
    )
  })

  it('rejects a stale claimed completion without changing the active run', async () => {
    const claim = await backend.claimOrEnqueue('claimed-completion', {})
    expect(claim).not.toBeNull()

    if (!backend.completeClaimed) {
      throw new Error('claimed completion is required')
    }
    const token = requireClaimToken(claim)
    expect(
      await backend.completeClaimed(claim!.id, `${token}:stale`),
    ).toBe('lease-lost')
    expect((await readJob(claim!.id)).status).toBe('active')
    expect(
      await backend.completeClaimed(claim!.id, token),
    ).toBe('completed')
    expect((await readJob(claim!.id)).status).toBe('completed')
  })

  // du-z0s: the in-memory backends drifted from Mongo in the fields a
  // transition leaves behind, and no test compared them.
  describe('fields each transition leaves behind', () => {
    const CLAIMED = new Date('2026-05-01T00:00:00.000Z')
    const SETTLED = new Date('2026-05-01T00:00:10.000Z')
    const FOLLOWER_NOTE =
      '(superseded: a queued follow-up already covers this work)'
    const PENDING_SCOPE = {
      dedupeKey: 'transition',
      dedupeScope: 'pending' as const,
    }

    interface Outcome {
      status: JobStatus
      failReason?: string
      failureKind?: string
      failedAt?: Date
      completedAt?: Date
      claimedAt?: Date
      claimToken?: string
    }

    beforeEach(() => {
      vi.useFakeTimers({ toFake: ['Date'] })
      vi.setSystemTime(CLAIMED)
    })

    /** Compares every field, so a field that should be gone must be gone. */
    async function expectOutcome(id: string, expected: Outcome): Promise<void> {
      const job = await readJob(id)
      expect(job).not.toHaveProperty('claimToken')
      const token = await fixture.storedToken(backend, id)
      expect({
        status: job.status,
        failReason: job.failReason,
        failureKind: job.failureKind,
        failedAt: job.failedAt,
        completedAt: job.completedAt,
        claimedAt: job.claimedAt,
        claimToken: token,
      }).toEqual(expected)
    }

    async function claimThenSettle(options: EnqueueOptions = {}) {
      const claim = await backend.claimOrEnqueue('transition', {}, options)
      const token = requireClaimToken(claim)
      vi.setSystemTime(SETTLED)
      return { id: claim!.id, token }
    }

    /** Leaves a pending job that failed once and still has its old claim. */
    async function failOnce(maxAttempts = 3, options: EnqueueOptions = {}) {
      const claimed = await claimThenSettle({
        ...options,
        maxAttempts,
        backoff: 'fixed',
        backoffDelay: 1_000,
      })
      expect(
        await backend.fail(claimed.id, 'first failure', claimed.token),
      ).toEqual({ status: 'retry-scheduled' })
      return claimed
    }

    const RETRY_DUE = new Date(SETTLED.getTime() + 60_000)

    it('complete', async () => {
      const { id, token } = await claimThenSettle()
      await backend.complete(id, token)
      await expectOutcome(id, {
        status: 'completed',
        completedAt: SETTLED,
        claimedAt: CLAIMED,
        claimToken: token,
      })
    })

    it('fail with attempts left', async () => {
      const { id, token } = await failOnce()
      await expectOutcome(id, {
        status: 'pending',
        failReason: 'first failure',
        claimedAt: CLAIMED,
        claimToken: token,
      })
    })

    it('the next attempt sees why the last one failed', async () => {
      const { id } = await failOnce()
      vi.setSystemTime(RETRY_DUE)
      const second = await claimJob('transition')
      expect(second.failReason).toBe('first failure')
      await expectOutcome(id, {
        status: 'active',
        failReason: 'first failure',
        claimedAt: RETRY_DUE,
        claimToken: requireClaimToken(second),
      })
    })

    it.each(['complete', 'completeClaimed'] as const)(
      '%s after an earlier failed attempt clears the old reason',
      async (method) => {
        const { id } = await failOnce()
        vi.setSystemTime(RETRY_DUE)
        const token = requireClaimToken(await claimJob('transition'))
        await backend[method]!(id, token)
        await expectOutcome(id, {
          status: 'completed',
          completedAt: RETRY_DUE,
          claimedAt: RETRY_DUE,
          claimToken: token,
        })
      },
    )

    it('fail with no attempts left', async () => {
      const { id, token } = await claimThenSettle({ maxAttempts: 1 })
      await backend.fail(id, 'spent', token)
      await expectOutcome(id, {
        status: 'failed',
        failReason: 'spent',
        failureKind: 'retries-exhausted',
        failedAt: SETTLED,
        claimedAt: CLAIMED,
        claimToken: token,
      })
    })

    it('failFatal', async () => {
      const { id, token } = await claimThenSettle()
      await backend.failFatal(id, 'poison', token)
      await expectOutcome(id, {
        status: 'failed',
        failReason: 'poison',
        failureKind: 'fatal',
        failedAt: SETTLED,
        claimedAt: CLAIMED,
        claimToken: token,
      })
    })

    it('completeClaimed on a failed job clears every failure field', async () => {
      const { id, token } = await claimThenSettle()
      await backend.failFatal(id, 'poison', token)
      expect(await backend.completeClaimed!(id, token)).toBe('completed')
      await expectOutcome(id, {
        status: 'completed',
        completedAt: SETTLED,
        claimedAt: CLAIMED,
        claimToken: token,
      })
    })

    it('fail behind a queued follower', async () => {
      const { id, token } = await claimThenSettle(PENDING_SCOPE)
      await enqueueJob('transition', {}, PENDING_SCOPE)
      expect(await backend.fail(id, 'boom', token)).toEqual({
        status: 'superseded',
      })
      await expectOutcome(id, {
        status: 'superseded',
        failReason: `boom ${FOLLOWER_NOTE}`,
        failedAt: SETTLED,
        claimedAt: CLAIMED,
        claimToken: token,
      })
    })

    it('release behind a queued follower', async () => {
      const { id, token } = await claimThenSettle(PENDING_SCOPE)
      await enqueueJob('transition', {}, PENDING_SCOPE)
      expect(await backend.release(id, token)).toEqual({ status: 'superseded' })
      await expectOutcome(id, {
        status: 'superseded',
        failReason: `Released ${FOLLOWER_NOTE}`,
        failedAt: SETTLED,
        claimedAt: CLAIMED,
        claimToken: token,
      })
    })

    it('release clears the claim', async () => {
      const { id, token } = await claimThenSettle()
      await backend.release(id, token)
      await expectOutcome(id, { status: 'pending' })
    })

    it('release keeps the reason of an earlier failed attempt', async () => {
      const { id } = await failOnce()
      vi.setSystemTime(RETRY_DUE)
      await backend.release(id, requireClaimToken(await claimJob('transition')))
      await expectOutcome(id, {
        status: 'pending',
        failReason: 'first failure',
      })
    })

    it('retry clears the failure and the dead claim', async () => {
      const { id, token } = await claimThenSettle()
      await backend.failFatal(id, 'poison', token)
      expect(await backend.retry(id)).toBe(true)
      await expectOutcome(id, { status: 'pending' })
    })

    // An operator lowers maxAttempts while a retry waits, so the job is spent
    // when a worker reaches it. The write also drops the last run's claim.
    it.each(['claimNext', 'claimNextByKey'] as const)(
      'spent at claim through %s',
      async (method) => {
        const { id } = await failOnce(3, PENDING_SCOPE)
        await fixture.editMaxAttempts(backend, id, 1)
        vi.setSystemTime(RETRY_DUE)
        expect(
          method === 'claimNext'
            ? await backend.claimNext('transition')
            : await backend.claimNextByKey!('transition', 'transition'),
        ).toBeNull()
        await expectOutcome(id, {
          status: 'failed',
          failReason: 'Retries exhausted before claim',
          failureKind: 'retries-exhausted',
          failedAt: RETRY_DUE,
        })
      },
    )
  })

  // du-z0s: Mongo stores a copy. The in-memory backends kept the producer's
  // object, so a later change to it rewrote a job that was already queued.
  describe('payload isolation', () => {
    const payload = () => ({ items: [{ n: 1 }], at: new Date(0) })
    function mutate(data: ReturnType<typeof payload>): void {
      data.items[0]!.n = 99
      data.items.push({ n: 2 })
      data.at.setTime(1)
    }

    it('a producer cannot change a job after enqueue', async () => {
      const data = payload()
      const id = await enqueueJob('isolated', data)
      mutate(data)
      expect((await readJob(id)).data).toEqual(payload())
    })

    it('a producer cannot change a job after claimOrEnqueue', async () => {
      const data = payload()
      const claim = await backend.claimOrEnqueue('isolated', data)
      mutate(data)
      expect((await readJob(claim!.id)).data).toEqual(payload())
    })

    it('a producer cannot change a coalesced follower', async () => {
      const options = {
        dedupeKey: 'isolated',
        dedupeScope: 'pending' as const,
        coalesce: 'latest' as const,
      }
      const active = await backend.claimOrEnqueue('isolated', {}, options)
      const created = payload()
      await backend.claimOrEnqueue('isolated', created, options)
      mutate(created)
      const query = { type: 'isolated', status: 'pending' }
      expect((await backend.findOne(query))!.data).toEqual(payload())

      const replaced = payload()
      await backend.claimOrEnqueue('isolated', replaced, options)
      mutate(replaced)
      expect((await backend.findOne(query))!.data).toEqual(payload())
      await active!.complete()
    })

    it('a handler that changes its payload does not change the retry', async () => {
      vi.useFakeTimers({ toFake: ['Date'] })
      const id = await enqueueJob('isolated', payload(), {
        backoff: 'fixed',
        backoffDelay: 1_000,
      })
      const first = await claimJob('isolated')
      mutate(first.data as ReturnType<typeof payload>)
      await backend.fail(id, 'transient', requireClaimToken(first))
      vi.setSystemTime(Date.now() + 60_000)
      expect((await claimJob('isolated')).data).toEqual(payload())
    })
  })

  // du-z0s: Mongo stored a missing key as null, but `Job` declares undefined.
  it('reports a missing dedupeKey and dedupeScope as undefined', async () => {
    const id = await enqueueJob('unkeyed')
    const claim = await claimJob('unkeyed')
    const inline = await backend.claimOrEnqueue('unkeyed', {})
    const views = [await readJob(id), claim, inline!]
    await backend.failFatal(id, 'dead', requireClaimToken(claim))
    views.push(...(await backend.listFailed({ type: 'unkeyed' })))

    expect(views).toHaveLength(4)
    for (const job of views) {
      expect(job.dedupeKey).toBeUndefined()
      expect(job.dedupeScope).toBeUndefined()
    }
  })
})

afterAll(closeMongo)
