/**
 * Regression: `shutdown()` resolved while the poll loops were still parked in
 * a plain `setTimeout`. Nothing cleared those timers, so they kept the event
 * loop alive for up to one `pollInterval` after a "graceful" shutdown — 60s
 * with change streams active. A service that awaited shutdown and expected to
 * exit instead hung.
 */
import { describe, expect, it } from 'vitest'

import { DummyBackend } from '../src/backends/DummyBackend'
import { JobQueue } from '../src/JobQueue'

import { silentLogger } from './testLogger'
import { waitUntil } from './waitUntil'

/** Timers currently holding the event loop open. */
function timerCount(): number {
  return process
    .getActiveResourcesInfo()
    .filter((r) => r === 'Timeout').length
}

describe('JobQueue.shutdown()', () => {
  it('leaves no armed poll timer behind', async () => {
    const before = timerCount()

    const queue = new JobQueue(new DummyBackend(), silentLogger)
    // Long enough that a leaked timer is unmistakable rather than a race.
    queue.process('slowpoll', async () => {}, {
      pollInterval: 300000,
    })
    await waitUntil(() => timerCount() > before)

    await queue.shutdown(1000)

    expect(timerCount()).toBe(before)
  })

  it('returns promptly instead of waiting out the poll interval', async () => {
    const queue = new JobQueue(new DummyBackend(), silentLogger)
    queue.process('slowpoll', async () => {}, {
      pollInterval: 300000,
    })
    await waitUntil(() => timerCount() > 0)

    const started = Date.now()
    await queue.shutdown(1000)

    expect(Date.now() - started).toBeLessThan(1000)
  })

  it('cancels the sleeps of every registered processor, not just one', async () => {
    const before = timerCount()

    const queue = new JobQueue(new DummyBackend(), silentLogger)
    for (const type of ['a', 'b', 'c']) {
      queue.process(type, async () => {}, {
        pollInterval: 300000,
      })
    }
    await waitUntil(() => timerCount() >= before + 3)

    await queue.shutdown(1000)

    expect(timerCount()).toBe(before)
  })

  it('still drains an in-flight job before resolving', async () => {
    const backend = new DummyBackend()
    const queue = new JobQueue(backend, silentLogger)

    let started = false
    let finished = false
    let release!: () => void
    const parked = new Promise<void>((resolve) => {
      release = resolve
    })

    queue.process('drainme', async () => {
      started = true
      await parked
      finished = true
    })
    await queue.enqueue('drainme', {})
    await waitUntil(() => started)

    const shutdown = queue.shutdown(5000)
    // Shutdown must not resolve while the handler is still running.
    await new Promise((r) => setTimeout(r, 50))
    expect(finished).toBe(false)

    release()
    await shutdown
    expect(finished).toBe(true)
  })

  it('is safe to call twice', async () => {
    const queue = new JobQueue(new DummyBackend(), silentLogger)
    queue.process('slowpoll', async () => {}, {
      pollInterval: 300000,
    })

    await queue.shutdown(1000)
    await expect(queue.shutdown(1000)).resolves.toBeUndefined()
  })

  // Symptom: every rolling deploy during a long job used up one retry. With
  // maxAttempts 3, three deploys left one real try. Graceful shutdown must
  // hand the claim's attempt back.
  it('graceful shutdown mid-job leaves the attempt count unchanged for the restart', async () => {
    const backend = new DummyBackend()
    const first = new JobQueue(backend, silentLogger)
    let started = false
    first.process(
      'long',
      async (_job, ctx) => {
        started = true
        await new Promise<void>((resolve) => {
          ctx.signal.addEventListener('abort', () => resolve(), { once: true })
        })
      },
      { pollInterval: 10 },
    )
    await first.enqueue('long', {}, { maxAttempts: 3 })
    await waitUntil(() => started)

    await first.shutdown(0)

    expect(backend.jobs[0].status).toBe('pending')
    expect(backend.jobs[0].attempt).toBe(0)

    // The restarted process sees a first attempt again.
    const second = new JobQueue(backend, silentLogger)
    const seen: number[] = []
    second.process(
      'long',
      async (job) => {
        seen.push(job.attempt)
      },
      { pollInterval: 10 },
    )
    await waitUntil(() => seen.length > 0)
    await second.shutdown(1000)
    expect(seen).toEqual([1])
  })

  /** A queue whose one claim has been sent, with its reply held back. */
  async function withClaimInFlight() {
    const backend = new DummyBackend()
    let reply!: () => void
    const replied = new Promise<void>((resolve) => {
      reply = resolve
    })
    let sent = false
    const claimNext = backend.claimNext.bind(backend)
    backend.claimNext = async <T,>(type: string) => {
      const job = await claimNext<T>(type)
      sent = true
      await replied
      return job
    }
    const queue = new JobQueue(backend, silentLogger)
    let ran = false
    queue.process('late', async () => {
      ran = true
    })
    await queue.enqueue('late', {}, { maxAttempts: 1 })
    await waitUntil(() => sent)
    return { backend, queue, reply, ran: () => ran }
  }

  // Symptom (du-io9): shutdown resolved while claimNext was in flight. The host
  // closed its client, the late claim could not be released, and the job sat
  // active with an attempt spent until the reaper ran.
  it('waits for an in-flight claim and hands its job back', async () => {
    const { backend, queue, reply } = await withClaimInFlight()

    let resolved = false
    const shutdown = queue.shutdown(5000).then(() => {
      resolved = true
    })
    await new Promise((r) => setTimeout(r, 20))
    expect(resolved).toBe(false)

    reply()
    await shutdown
    expect(backend.jobs[0]).toMatchObject({ status: 'pending', attempt: 0 })
  })

  it('never starts the handler for a claim that lands after shutdown began', async () => {
    const { queue, reply, ran } = await withClaimInFlight()

    const shutdown = queue.shutdown(5000)
    reply()
    await shutdown
    await new Promise((r) => setTimeout(r, 20))

    expect(ran()).toBe(false)
  })

  it('resolves at its deadline when a claim hangs', async () => {
    const { queue } = await withClaimInFlight()

    const started = Date.now()
    await queue.shutdown(100)
    const elapsed = Date.now() - started

    expect(elapsed).toBeGreaterThanOrEqual(95)
    expect(elapsed).toBeLessThan(1000)
  })

  // Symptom: with a frozen mongod, closing the change stream never returned, so
  // shutdown hung and the signal handlers ignored every SIGTERM meanwhile.
  it('resolves when the backend never finishes shutting down, and logs a late failure', async () => {
    const backend = new DummyBackend()
    let fail!: (err: Error) => void
    backend.shutdown = () =>
      new Promise<void>((_resolve, reject) => {
        fail = reject
      })
    const warnings: unknown[][] = []
    const logger = {
      ...silentLogger,
      warn: (...args: unknown[]) => void warnings.push(args),
      child: () => logger,
    }
    const queue = new JobQueue(backend, logger)

    const outcome = await Promise.race([
      queue.shutdown(50).then(() => 'resolved'),
      new Promise((resolve) => setTimeout(() => resolve('hung'), 3000)),
    ])
    expect(outcome).toBe('resolved')

    const err = new Error('connection lost')
    fail(err)
    await new Promise((r) => setTimeout(r, 0))
    expect(warnings).toContainEqual([
      { err },
      'backend shutdown failed after its deadline',
    ])
  })

  it('waits for an in-flight claimOrEnqueue and hands its job back', async () => {
    const backend = new DummyBackend()
    const claimOrEnqueue = backend.claimOrEnqueue.bind(backend)
    backend.claimOrEnqueue = async <T,>(type: string, data: T) => {
      const handle = await claimOrEnqueue(type, data)
      await new Promise((r) => setTimeout(r, 20))
      return handle
    }
    const queue = new JobQueue(backend, silentLogger)
    const claim = queue.claimOrEnqueue('late', {})
    const rejected = expect(claim).rejects.toThrow('shutting down')

    await queue.shutdown(5000)

    expect(backend.jobs[0]).toMatchObject({ status: 'pending', attempt: 0 })
    await rejected
  })

  it('waits for an in-flight follower claim and hands its job back', async () => {
    const backend = new DummyBackend()
    let reply!: () => void
    const replied = new Promise<void>((resolve) => {
      reply = resolve
    })
    let sent = false
    const claimNextByKey = backend.claimNextByKey.bind(backend)
    backend.claimNextByKey = async <T,>(type: string, key: string) => {
      const handle = await claimNextByKey<T>(type, key)
      sent = true
      await replied
      return handle
    }
    const queue = new JobQueue(backend, silentLogger)
    const options = { dedupeKey: 'k', dedupeScope: 'pending' as const }
    const leader = await queue.claimOrEnqueue('late', 'leader', options)
    await queue.enqueue('late', 'follower', options)
    const ran: unknown[] = []
    const chain = queue
      .runClaimed(leader!, async (job) => {
        ran.push(job.data)
      })
      .catch(() => undefined)
    await waitUntil(() => sent)

    setTimeout(reply, 20)
    await queue.shutdown(5000)

    const follower = backend.jobs.find((job) => job.data === 'follower')
    expect(follower).toMatchObject({ status: 'pending', attempt: 0 })
    await chain
    expect(ran).toEqual(['leader'])
  })
})
