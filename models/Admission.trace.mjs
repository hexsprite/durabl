import assert from 'node:assert/strict'
import { setImmediate } from 'node:timers/promises'
import { ImmediateBackend, JobQueue } from '../dist/index.mjs'

export default async function trace() {
  const queue = new JobQueue(new ImmediateBackend())
  let finish
  const handlerGate = new Promise(resolve => { finish = resolve })
  const started = []
  const snapshot = () => ({
    used: processor.activeCount,
    closed: !processor.running,
    lateStart: started.some(run => run.afterShutdown),
  })
  queue.process('work', async job => {
    started.push({ client: job.data, afterShutdown: !processor.running })
    events.push({ action: 'Admit', params: [job.data], state: snapshot() })
    await handlerGate
  }, { concurrency: 1 })
  // Observe the slot ledger synchronously at the enqueue/shutdown boundaries.
  const processor = queue.processors.get('work')
  const events = [{ state: snapshot() }]
  try {
    const first = queue.enqueue('work', 1)
    events.push({ action: 'Reserve', params: [1], state: snapshot() })
    await setImmediate()
    assert.deepEqual(started.map(run => run.client), [1])
    const second = queue.enqueue('work', 2)
    assert.equal(processor.inlineSlotWaiters.length, 1)
    events.push({ action: 'QueueWaiter', params: [2], state: snapshot() })
    const closing = queue.shutdown()
    assert.equal(processor.inlineSlotWaiters.length, 0)
    events.push({ action: 'Shutdown', state: snapshot() })
    finish()
    await Promise.all([first, second, closing])
    events.push({ action: 'Release', params: [1], state: snapshot() })
    return events
  } finally {
    finish()
    await queue.shutdown(0)
  }
}
