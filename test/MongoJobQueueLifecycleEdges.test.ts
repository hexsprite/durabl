/** A Mongo worker's first and last claims: boot backlog and shutdown races. */
import { MongoClient, type Db } from 'mongodb'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'

import { MongoJobQueue } from '../src/backends/MongoJobQueue'
import { JobQueue } from '../src/JobQueue'
import type { JobDoc } from '../src/types'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'
import { silentLogger } from './testLogger'
import { waitUntil } from './waitUntil'

let db: Db
let uri: string
let isReplicaSet: boolean

beforeAll(async () => {
  ;({ db, uri, isReplicaSet } = await getMongo())
})

afterAll(async () => {
  await closeMongo()
})

describe('shutdown with a claim in flight (du-io9)', () => {
  // Symptom: shutdown resolved first, the host closed its client, and the late
  // claim could not be released. The job stayed active with its attempt spent.
  it('leaves the job pending with its attempt intact after the host closes its client', async () => {
    const collectionName = uniqueCollectionName('late_claim')
    const client = await MongoClient.connect(uri)
    const backend = new MongoJobQueue({
      db: client.db(db.databaseName),
      collectionName,
    })
    await backend.startup()
    let sent = false
    const claimNext = backend.claimNext.bind(backend)
    backend.claimNext = async <T,>(type: string) => {
      const job = await claimNext<T>(type)
      sent = true
      await new Promise((resolve) => setTimeout(resolve, 200))
      return job
    }
    const queue = new JobQueue(backend, silentLogger)
    queue.process('late', async () => {})
    await queue.enqueue('late', {}, { maxAttempts: 1 })
    await waitUntil(() => sent)

    await queue.shutdown(5000)
    await client.close()
    // Past the late reply, so the broken code has had its chance to release.
    await new Promise((resolve) => setTimeout(resolve, 300))

    const jobs = db.collection<JobDoc>(collectionName)
    expect(await jobs.findOne({})).toMatchObject({ status: 'pending', attempt: 0 })
    await jobs.drop()
  })
})

describe('boot backlog with change streams on (du-1f4)', () => {
  // The unrelated write matters: without it the stream replays the enqueue
  // and hides the bug.
  async function seedBacklog(): Promise<string> {
    const collectionName = uniqueCollectionName('boot_backlog')
    const producer = new MongoJobQueue({ db, collectionName })
    await producer.startup()
    await producer.enqueue('t', 'backlog')
    await producer.shutdown()
    await db.collection('unrelated').insertOne({ noise: true })
    return collectionName
  }

  // Symptom: the job was not picked up until the 60s safety poll.
  it('claims the backlog promptly', async () => {
    if (!isReplicaSet) return
    const collectionName = await seedBacklog()
    const backend = new MongoJobQueue({
      db,
      collectionName,
      useChangeStreams: true,
    })
    await backend.startup()
    const queue = new JobQueue(backend, silentLogger)
    const ran: unknown[] = []
    queue.process('t', async (job) => {
      ran.push(job.data)
    })
    try {
      await waitUntil(() => ran.length > 0, 5000)
      expect(ran).toEqual(['backlog'])
    } finally {
      await queue.shutdown(1000)
      await db.collection(collectionName).drop()
    }
  })

  // Symptom: a job that lands after the processor's first claim but before the
  // stream opens is seen by neither.
  it('nudges processors when the stream first opens', async () => {
    if (!isReplicaSet) return
    const collectionName = uniqueCollectionName('first_open')
    const backend = new MongoJobQueue({
      db,
      collectionName,
      useChangeStreams: true,
    })
    const nudges: string[] = []
    backend.onJobAvailable((type) => {
      nudges.push(type)
    })
    try {
      await backend.startup()
      expect(nudges).toContain('')
    } finally {
      await backend.shutdown()
      await db.collection(collectionName).drop()
    }
  })

  it('shuts down cleanly while startup and the first claim are in flight', async () => {
    if (!isReplicaSet) return
    const collectionName = await seedBacklog()
    const backend = new MongoJobQueue({
      db,
      collectionName,
      useChangeStreams: true,
    })
    const queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {})
    const starting = queue.startup().catch(() => undefined)
    await queue.shutdown(5000)
    await starting

    const job = await db.collection<JobDoc>(collectionName).findOne({})
    expect(job?.status).not.toBe('active')
    await db.collection(collectionName).drop()
  })
})
