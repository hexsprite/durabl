import assert from 'node:assert/strict'
import { withMongoTrace } from './mongo-trace.mjs'

export default function trace() {
  return withMongoTrace(async (backend, collection) => {
    const options = { dedupeKey: 'one', dedupeScope: 'pending', coalesce: 'latest' }
    const first = await backend.claimOrEnqueue('work', 3, options)
    const snapshot = async () => {
      const docs = await collection.find({ dedupeKey: 'one' }).toArray()
      const payload = status => {
        const matching = docs.filter(job => job.status === status)
        assert.ok(matching.length <= 1)
        return matching[0]?.data ?? 0
      }
      return { active: payload('active'), pending: payload('pending'),
        retired: docs.filter(job => job.status === 'completed').map(job => job.data) }
    }
    const events = [{ state: await snapshot() }]
    const update = collection.updateOne.bind(collection)
    const insert = collection.insertOne.bind(collection)
    let producer
    collection.updateOne = async (...args) => {
      const result = await update(...args)
      events.push({ action: args[2]?.upsert ? 'Upsert' : 'Replace', params: [producer], state: await snapshot() })
      return result
    }
    collection.insertOne = async (...args) => {
      try {
        return await insert(...args)
      } finally {
        events.push({ action: 'Insert', params: [producer], state: await snapshot() })
      }
    }
    for (producer of [1, 2]) {
      assert.equal(await backend.claimOrEnqueue('work', producer, options), null)
    }
    collection.updateOne = update
    collection.insertOne = insert
    await first.complete()
    events.push({ action: 'Retire', state: await snapshot() })
    await backend.claimNextByKey('work', 'one')
    events.push({ action: 'Claim', state: await snapshot() })
    return events
  })
}
