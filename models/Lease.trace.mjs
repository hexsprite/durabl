// Observe the lease at the same Mongo write boundary as the heartbeat regression.
import { setTimeout as delay } from 'node:timers/promises'
import { MongoMemoryReplSet } from 'mongodb-memory-server'
import { MongoClient } from 'mongodb'
import { MongoJobQueue } from '../dist/index.mjs'

export default async function trace() {
  const server = await MongoMemoryReplSet.create({ replSet: { count: 1 } })
  const client = new MongoClient(server.getUri())
  try {
    await client.connect()
    const queue = new MongoJobQueue({ db: client.db('lease_trace') })
    await queue.startup()
    const collection = queue.getCollection()
    const id = await queue.enqueue('work', {})
    let originalToken
    const snapshot = async () => {
      const doc = await collection.findOne({ _id: id })
      // Normalize the UUID to its claim generation.
      return { status: doc.status, token: doc.claimToken ? (doc.claimToken === originalToken ? 1 : 2) : 0 }
    }
    const events = [{ state: await snapshot() }]
    const job = await queue.claimNext('work')
    originalToken = job.claimToken
    events.push({ action: 'Claim', state: await snapshot() })
    for (let tick = 0; tick < 2; tick++) {
      await delay(30)
      events.push({ action: 'Tick', state: await snapshot() })
    }
    const update = collection.updateOne.bind(collection)
    collection.updateOne = async (...args) => {
      collection.updateOne = update
      events.push({ action: 'ReadExpired', state: await snapshot() })
      await queue.heartbeat(id, originalToken)
      events.push({ action: 'Heartbeat', params: [1], state: await snapshot() })
      return update(...args)
    }
    const recovered = await queue.recoverStuckJobs(30)
    events.push({ action: 'Recover', state: { ...await snapshot(), revokedFresh: recovered > 0 } })
    await queue.shutdown()
    return events
  } finally {
    await client.close()
    await server.stop()
  }
}
