import assert from 'node:assert/strict'
import { Buffer } from 'node:buffer'
import { withMongoTrace } from './mongo-trace.mjs'

export default function trace() {
  return withMongoTrace(async (backend, collection) => {
    const first = await backend.claimOrEnqueue('work', {})
    const tokens = [first.claimToken]
    const answers = []
    const snapshot = async () => {
      const doc = await collection.findOne({ _id: first.id })
      const receipts = Object.entries(doc.terminalReceipts ?? {}).flatMap(([key, ops]) => {
        const token = Buffer.from(key.slice('token_'.length), 'base64url').toString()
        return Object.keys(ops).map(op => [tokens.indexOf(token) + 1, op])
      })
      return { status: doc.status, receipts, answers: [...answers] }
    }
    const events = [{ state: await snapshot() }]
    // Drop the acknowledgment at the client boundary after the real commit.
    await first.release()
    events.push({ action: 'Write', params: [[1, 'release']], state: await snapshot() })
    const second = await backend.claimNext('work')
    assert.notEqual(second.claimToken, first.claimToken)
    tokens.push(second.claimToken)
    events.push({ action: 'Reclaim', state: await snapshot() })
    if ((await first.release()).status === 'released') answers.push([1, 'release'])
    events.push({ action: 'RetryMiss', params: [[1, 'release']], state: await snapshot() })
    assert.equal((await backend.complete(first.id, second.claimToken)).status, 'completed')
    answers.push([2, 'complete'])
    events.push({ action: 'Write', params: [[2, 'complete']], state: await snapshot() })
    return events
  })
}
