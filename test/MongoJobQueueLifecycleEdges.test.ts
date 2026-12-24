/** A Mongo worker's last claim: shutdown races. */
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

beforeAll(async () => {
  ;({ db, uri } = await getMongo())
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
