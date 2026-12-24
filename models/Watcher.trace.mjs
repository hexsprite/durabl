import assert from 'node:assert/strict'
import { setTimeout as delay } from 'node:timers/promises'
import { withMongoTrace } from './mongo-trace.mjs'

export default function trace() {
  let nudges = 0
  return withMongoTrace(async (queue, collection, db) => {
    const watcher = queue.watcher
    const streams = [watcher.stream]
    const state = () => ({
      generation: streams.length,
      stream: streams.indexOf(watcher.stream) + 1,
      timers: Number(watcher.reconnectTimer !== null),
      stopped: watcher.stopped, nudges,
    })
    // Startup has already opened the first stream. An action as the first
    // observation leaves the model's initial state implicit.
    const events = [{ action: 'Open', state: state() }]
    const watch = collection.watch.bind(collection)
    collection.watch = (...args) => {
      const stream = watch(...args)
      streams.push(stream)
      return stream
    }
    const command = db.command.bind(db)
    db.command = (...args) => {
      if (args[0].hello) events.push({ action: 'Fire', state: state() })
      return command(...args)
    }
    streams[0].emit('error', new Error('trace: interrupt stream'))
    streams[0].emit('close')
    events.push({ action: 'Event', params: [1, 'error'], state: state() })
    for (let i = 0; i < 500 && streams.length === 1; i++) await delay(20)
    assert.equal(streams.length, 2, 'watcher must reopen')
    events.push({ action: 'Open', state: state() })
    await queue.shutdown()
    events.push({ action: 'Stop', state: state() })
    return events
  }, { useChangeStreams: true }, queue => {
    // Subscribed before startup, so the first open is counted too.
    queue.onJobAvailable(type => { if (type === '') nudges++ })
  })
}
