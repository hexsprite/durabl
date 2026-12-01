// Exercise the built queue. Only sweep entry/exit and public calls are visible.
import assert from 'node:assert/strict'
import { clearTimeout, setTimeout } from 'node:timers'
import { DummyBackend, JobQueue } from '../dist/index.mjs'

export default async function trace() {
  const backend = new DummyBackend()
  const queue = new JobQueue(backend)
  let busy = 0
  const events = [{ state: { busy } }]
  const observe = action => events.push({ action, state: { busy } })
  let entered, release
  const paused = new Promise(resolve => { entered = resolve })
  const gate = new Promise(resolve => { release = resolve })
  let calls = 0
  backend.recoverStuckJobs = async () => {
    busy++
    observe('Begin')
    if (++calls === 2) {
      entered()
      await gate
    }
    busy--
    observe('End')
    return 0
  }

  let timeout
  try {
    observe('Start')
    await queue.startReaper(1)
    await Promise.race([paused, new Promise((_, reject) => {
      timeout = setTimeout(() => reject(new Error('periodic sweep never began')), 5000)
    })])
    observe('Stop')
    queue.stopReaper()
    observe('Start')
    const restart = queue.startReaper(60000)
    release()
    await restart
    assert.equal(calls, 3, 'restart must run its startup sweep')
    return events
  } finally {
    clearTimeout(timeout)
    release()
    queue.stopReaper()
    await queue.shutdown()
  }
}
