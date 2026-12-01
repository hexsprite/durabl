import assert from 'node:assert/strict'
import { testOrchestration } from '../dist/testing/index.mjs'

export default async function trace() {
  const events = []
  const keys = new Set()
  let effects = 0
  let answer = 0
  const snapshot = () => ({
    attempt: run.attempts,
    effects, answer,
    record: run.steps[0]?.result ?? 0,
    keys: [...keys].map(key => {
      const parts = key.split(':')
      assert.equal(parts.length, 3)
      const [id, seq, name] = parts
      return [id, Number(seq), name]
    }),
  })
  const run = testOrchestration(async (job, ctx) => {
    if (run.attempts === 1) events.push({ state: snapshot() })
    else events.push({ action: 'Crash', state: snapshot() })
    const hadRecord = run.steps.length > 0
    if (!hadRecord) events.push({ action: 'Lookup', state: snapshot() })
    answer = await ctx.step('charge', async ({ idempotencyKey }) => {
      keys.add(idempotencyKey)
      effects++
      events.push({ action: 'Invoke', state: snapshot() })
      return job.attempt
    })
    events.push({ action: hadRecord ? 'Lookup' : 'Ack', state: snapshot() })
  }, { jobId: 'job-1' })
  // The real context commits the step. The harness interrupts before ack.
  await run.crashAfter('charge')
  events.push({ action: 'Append', state: snapshot() })
  await run.resume()
  return events
}
