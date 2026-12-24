// One isolated replica set per scenario. Hooks may wrap real driver calls.
import { MongoMemoryReplSet } from 'mongodb-memory-server'
import { MongoClient } from 'mongodb'
import { MongoJobQueue } from '../dist/index.mjs'

export async function withMongoTrace(observe, options = {}, beforeStartup = () => {}) {
  const server = await MongoMemoryReplSet.create({ replSet: { count: 1 } })
  const client = new MongoClient(server.getUri())
  try {
    await client.connect()
    const db = client.db('trace')
    const backend = new MongoJobQueue({ db, ...options })
    try {
      beforeStartup(backend)
      await backend.startup()
      return await observe(backend, backend.getCollection(), db)
    } finally {
      await backend.shutdown()
    }
  } finally {
    await client.close()
    await server.stop()
  }
}
