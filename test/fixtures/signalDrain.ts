/** Child process for JobQueueSignals.test.ts: drains one job on SIGTERM. */
import { DummyBackend } from '../../src/backends/DummyBackend'
import { JobQueue } from '../../src/JobQueue'
import type { Logger } from '../../src/logger'

const say = (line: string) => process.stdout.write(`${line}\n`)
const logger: Logger = {
  debug: () => {},
  info: (_fields, message) => say(message ?? ''),
  warn: (_fields, message) => say(message ?? ''),
  error: (_fields, message) => say(message ?? ''),
  child: () => logger,
}

const queue = new JobQueue(new DummyBackend(), logger)
queue.installSignalHandlers({ timeoutMs: 10_000 })
queue.process('t', async () => {
  say('job started')
  // The parent closes stdin once both signals are sent.
  await new Promise<void>((resolve) => {
    process.stdin.once('end', resolve).resume()
  })
  say('job finished')
})
void queue.enqueue('t', {})

const poll = setInterval(() => {
  if (!queue.draining) return
  clearInterval(poll)
  void queue.draining.then(() => {
    say('drained')
    process.exit(0)
  })
}, 5)
