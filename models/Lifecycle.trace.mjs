import assert from 'node:assert/strict'
import { withMongoTrace } from './mongo-trace.mjs'

export default function trace() {
  return withMongoTrace(async (backend, collection) => {
    const options = { dedupeKey: 'resource', dedupeScope: 'pending', maxAttempts: 2 }
    const id = await backend.enqueue('work', {}, options)
    const tokens = []
    const snapshot = async () => {
      const job = await collection.findOne({ _id: id })
      const pending = await collection.countDocuments({ _id: { $ne: id }, status: 'pending' })
      if (job.claimToken) assert.ok(tokens.includes(job.claimToken), 'unrecognized stored token')
      return { status: job.status, attempt: job.attempt, holder: tokens.indexOf(job.claimToken) + 1,
        generation: tokens.length, follower: pending > 0 }
    }
    const events = [{ state: await snapshot() }]
    const claim = async () => {
      const job = await backend.claimNext('work')
      assert.ok(job?.claimToken && !tokens.includes(job.claimToken))
      tokens.push(job.claimToken)
      events.push({ action: 'Claim', state: await snapshot() })
      return job.claimToken
    }
    await backend.release(id, await claim())
    events.push({ action: 'Settle', params: [1, 'release'], state: await snapshot() })
    await backend.failFatal(id, 'permanent', await claim())
    events.push({ action: 'Settle', params: [2, 'fatal'], state: await snapshot() })
    assert.equal(await backend.retry(id), true)
    events.push({ action: 'Replay', state: await snapshot() })
    const token = await claim()
    await backend.enqueue('work', {}, options)
    events.push({ action: 'EnqueueFollower', state: await snapshot() })
    await backend.fail(id, 'covered by follower', token)
    events.push({ action: 'Settle', params: [3, 'fail'], state: await snapshot() })
    return events
  })
}
