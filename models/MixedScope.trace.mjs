// Force two first producers past their reads. Observe actual stored jobs and
// public conflict errors after each producer returns.
import { MongoMemoryReplSet } from 'mongodb-memory-server'
import { MongoClient } from 'mongodb'
import { DedupeScopeConflictError, MongoJobQueue } from '../dist/index.mjs'

export default async function trace() {
  const server = await MongoMemoryReplSet.create({ replSet: { count: 1 } })
  const client = new MongoClient(server.getUri())
  try {
    await client.connect()
    const backend = new MongoJobQueue({ db: client.db('conformance') })
    await backend.startup()
    const collection = backend.getCollection()
    const conflicts = []
    const snapshot = async () => ({
      jobs: (await collection.find({ status: 'active' }).toArray()).map(job => job.data.producer),
      conflicts: [...conflicts],
    })
    const events = [{ state: await snapshot() }]
    const claim = async (producer, scope) => {
      events.push({ action: 'Begin', params: [producer, 'active'], state: await snapshot() })
      try {
        await backend.claimOrEnqueue('sync', { producer }, { dedupeKey: 'k', dedupeScope: scope })
      } catch (error) {
        if (!(error instanceof DedupeScopeConflictError)) throw error
        conflicts.push(producer)
      }
      events.push({ action: 'Write', params: [producer], state: await snapshot() })
    }
    const insert = collection.insertOne.bind(collection)
    collection.insertOne = async (...args) => {
      collection.insertOne = insert
      await claim(2, 'pending')
      return insert(...args)
    }
    await claim(1, 'pending+active')
    await backend.shutdown()
    return events
  } finally {
    await client.close()
    await server.stop()
  }
}
