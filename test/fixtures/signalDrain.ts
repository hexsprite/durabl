/**
 * Child process for JobQueueSignals.test.ts.
 *
 * argv: `await` waits for the drain and exits by itself. `reraise` acts like
 * NestJS enableShutdownHooks: on SIGTERM it removes its own listener, cleans
 * up, and sends SIGTERM again to end the process. `idle` runs no job.
 */
import { DummyBackend } from '../../src/backends/DummyBackend'
import { JobQueue } from '../../src/JobQueue'
import type { Logger } from '../../src/logger'

const reraise = process.argv.includes('reraise')
const idle = process.argv.includes('idle')

const say = (line: string) => process.stdout.write(`${line}\n`)
const logger: Logger = {
  debug: () => {},
  info: (_fields, message) => say(message ?? ''),
  warn: (_fields, message) => say(message ?? ''),
  error: (_fields, message) => say(message ?? ''),
  child: () => logger,
}

/** Closing a change stream takes a round trip, so even an idle drain does. */
class SlowToClose extends DummyBackend {
  override async shutdown(): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, 50))
  }
}

const queue = new JobQueue(new SlowToClose(), logger)
queue.installSignalHandlers({ timeoutMs: 10_000 })
queue.process('t', async () => {
  say('ready')
  // The parent closes stdin once the drain is under way.
  await new Promise<void>((resolve) => {
    process.stdin.once('end', resolve).resume()
  })
  say('job finished')
})
if (idle) say('ready')
else void queue.enqueue('t', {})

// An open server keeps a real host alive.
setInterval(() => {}, 1000)

if (reraise) {
  process.once('SIGTERM', () => {
    setImmediate(() => process.kill(process.pid, 'SIGTERM'))
  })
} else {
  const poll = setInterval(() => {
    if (!queue.draining) return
    clearInterval(poll)
    void queue.draining.then(() => {
      say('drained')
      process.exit(0)
    })
  }, 5)
}
