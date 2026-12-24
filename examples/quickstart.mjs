/**
 * Minimal end-to-end durabl example. Run it directly:
 *
 *   MONGO_URL="mongodb://localhost:27017/?replicaSet=rs0" node examples/quickstart.mjs
 *
 * Shows the whole loop: connect, register a processor, enqueue, drain, exit.
 * Exits non-zero if the jobs do not complete.
 * Deliberately small — the interesting parts are the two lines most first-time
 * users leave out, marked below.
 */
import { MongoClient } from 'mongodb'
import { JobQueue, MongoJobQueue } from 'durabl'

const url = process.env.MONGO_URL
if (!url) {
  console.error('set MONGO_URL to a Mongo connection string')
  process.exit(1)
}

const client = await MongoClient.connect(url)
const backend = new MongoJobQueue({
  db: client.db('durabl_example'),
  collectionName: 'example_jobs',
})
await backend.startup() // creates indexes

const completed = new Set()
const queue = new JobQueue(backend, undefined, {
  // Optional: lifecycle events for metrics. Logs are for humans, this is for
  // counters.
  onJobEvent: (e) => {
    console.log('[event]', e.kind, e.jobId ?? '')
    if (e.kind === 'completed') completed.add(e.jobId)
  },
})

// (1) Run the reaper somewhere. Without it, a job whose worker dies stays
//     `active` forever — and if it holds a dedupeKey, it blocks every future
//     job for that key. One process is enough.
queue.startReaper()

// (2) Drain on SIGTERM. Without it, a deploy kills in-flight handlers, they sit
//     active until the visibility timeout, burn an attempt, and re-run their
//     side effects from the top.
queue.installSignalHandlers({ timeoutMs: 10_000 })

queue.process(
  'greet',
  async (job) => {
    console.log(`hello, ${job.data.name}`)
    // Returning completes the job. Throwing retries it with backoff.
  },
  { concurrency: 2 },
)

// dedupeKey makes this idempotent: run the script twice, one greeting per name
// while the first is still pending.
// `enqueue` returns null when dedupe finds the job already waiting.
const enqueued = [
  await queue.enqueue('greet', { name: 'world' }, { dedupeKey: 'greet:world' }),
  await queue.enqueue('greet', { name: 'again' }, { dedupeKey: 'greet:again' }),
].filter(Boolean)

// Wait for the backlog to drain, with a deadline. The stats also carry backlog
// age — the metric worth alerting on, because depth alone cannot tell healthy
// from stuck.
const deadline = Date.now() + 10_000
let stats
let drained = false
while (!drained && Date.now() < deadline) {
  await new Promise((r) => setTimeout(r, 100))
  stats = await queue.getStats('greet')
  drained =
    stats.pending + stats.active === 0 && enqueued.every((id) => completed.has(id))
}
console.log('stats:', stats)
if (!drained) {
  console.error('the jobs did not complete within 10s')
  process.exitCode = 1
}

await queue.shutdown()
await client.close()
