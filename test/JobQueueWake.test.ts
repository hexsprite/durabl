/**
 * Wake handling in the claim loop: what happens to a wake that arrives at a
 * bad moment, and how soon a processor claims again.
 *
 * With push on, the safety poll is 60s away. Every test here failed by making
 * a ready job wait for that poll.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { DummyBackend } from '../src/backends/DummyBackend'
import { JobQueue } from '../src/JobQueue'
import type { Job } from '../src/types'

import { silentLogger } from './testLogger'

type Claim = () => Promise<Job | null>

/** In-memory backend that records claim times and can bend single claims. */
class ScriptedBackend extends DummyBackend {
  readonly claimTimes: number[] = []
  readonly claimTypes: string[] = []
  /** Wraps each claim. The default passes it through. */
  intercept: (claim: Claim) => Promise<Job | null> = (claim) => claim()

  override async claimNext<T>(type: string): Promise<Job<T> | null> {
    this.claimTimes.push(Date.now())
    this.claimTypes.push(type)
    return (await this.intercept(() => super.claimNext(type))) as Job<T> | null
  }

  resetClaims(): void {
    this.claimTimes.length = 0
    this.claimTypes.length = 0
  }
}

/** Same backend with a push listener, like Mongo with change streams on. */
class PushBackend extends ScriptedBackend {
  push: (type: string) => void = () => {}

  onJobAvailable(listener: (type: string) => void): () => void {
    this.push = listener
    return () => {
      this.push = () => {}
    }
  }
}

function gate(): { opened: Promise<void>; open: () => void } {
  let open!: () => void
  const opened = new Promise<void>((resolve) => {
    open = resolve
  })
  return { opened, open }
}

/** Reads the queue now, then delivers the answer when the gate opens. */
function answerLate(opened: Promise<void>): (claim: Claim) => Promise<Job | null> {
  return async (claim) => {
    const job = await claim()
    await opened
    return job
  }
}

const settle = () => vi.advanceTimersByTimeAsync(0)
const outage = () => Promise.reject(new Error('NotWritablePrimary'))

let queue: JobQueue

beforeEach(() => {
  vi.useFakeTimers()
})

afterEach(async () => {
  await queue.shutdown(0)
  vi.useRealTimers()
})

describe('a wake during an in-flight claim (du-h6t)', () => {
  // Symptom: the wake saw the slot in use and returned. The claim holding the
  // slot then came back empty, and the job waited for the 60s safety poll.
  it('claims a job at once when it was enqueued during a claim that came back empty', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    const ran: unknown[] = []
    queue.process('t', async (job) => {
      ran.push(job.data)
    })
    await settle()

    const late = gate()
    backend.intercept = answerLate(late.opened)
    backend.push('t')
    await settle()
    backend.intercept = (claim) => claim()
    await queue.enqueue('t', 'missed')
    late.open()
    await settle()

    expect(ran).toEqual(['missed'])
  })

  it('claims every job missed while all slots were claiming', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    let active = 0
    queue.process(
      't',
      () => {
        active++
        return new Promise(() => {})
      },
      { concurrency: 2 },
    )
    await settle()

    const first = gate()
    const second = gate()
    backend.intercept = answerLate(first.opened)
    backend.push('t')
    backend.intercept = answerLate(second.opened)
    backend.push('t')
    await settle()
    backend.intercept = (claim) => claim()
    await queue.enqueue('t', 1)
    await queue.enqueue('t', 2)

    first.open()
    await settle()
    expect(active).toBe(1)
    // The second claim also read the queue before the jobs existed.
    second.open()
    await settle()
    expect(active).toBe(2)
  })

  it('costs one more claim on an idle queue, not a loop', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {})
    await settle()
    backend.resetClaims()

    const late = gate()
    backend.intercept = answerLate(late.opened)
    backend.push('t')
    backend.push('t')
    backend.push('t')
    await settle()
    backend.intercept = (claim) => claim()
    late.open()
    await vi.advanceTimersByTimeAsync(50_000)

    expect(backend.claimTimes).toHaveLength(2)
  })

  it('makes no extra claim when no wake was missed', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {})
    await settle()
    backend.resetClaims()

    backend.push('t')
    await vi.advanceTimersByTimeAsync(50_000)

    expect(backend.claimTimes).toHaveLength(1)
  })
})

describe('the first claim with push on (du-1f4)', () => {
  // Symptom: a worker that booted onto a backlog slept 60s before it looked.
  it('claims an existing backlog when the processor registers', async () => {
    const backend = new PushBackend()
    await backend.enqueue('t', 'backlog')
    queue = new JobQueue(backend, silentLogger)
    const ran: unknown[] = []
    queue.process('t', async (job) => {
      ran.push(job.data)
    })
    await settle()

    expect(ran).toEqual(['backlog'])
  })

  it('claims in registration order, up to each concurrency cap', async () => {
    const backend = new PushBackend()
    for (let i = 0; i < 4; i++) {
      await backend.enqueue('a', i)
      await backend.enqueue('b', i)
    }
    queue = new JobQueue(backend, silentLogger)
    const active = { a: 0, b: 0 }
    const park = (type: 'a' | 'b') => () => {
      active[type]++
      return new Promise<void>(() => {})
    }
    queue.process('b', park('b'), { concurrency: 3 })
    queue.process('a', park('a'), { concurrency: 2 })
    await settle()

    expect(backend.claimTypes.slice(0, 2)).toEqual(['b', 'a'])
    expect(active).toEqual({ a: 2, b: 3 })
  })
})

describe('a wake-driven claim that throws (du-7h0)', () => {
  // Symptom: one NotWritablePrimary error left the job waiting 59.9s. The
  // catch set a backoff that only the sleeping poll loop could read.
  it('claims again after the backoff, not at the safety poll', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    const ran: unknown[] = []
    queue.process('t', async (job) => {
      ran.push(job.data)
    })
    await settle()

    backend.intercept = outage
    await queue.enqueue('t', 'x')
    await settle()
    backend.intercept = (claim) => claim()

    await vi.advanceTimersByTimeAsync(999)
    expect(ran).toEqual([])
    await vi.advanceTimersByTimeAsync(1)
    expect(ran).toEqual(['x'])
  })

  it('does not let a burst of failed wakes inflate or postpone the retry', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {}, { concurrency: 10 })
    await settle()

    backend.intercept = outage
    for (let i = 0; i < 10; i++) backend.push('t')
    await vi.advanceTimersByTimeAsync(500)
    backend.push('t')
    await settle()
    backend.resetClaims()

    await vi.advanceTimersByTimeAsync(500)
    expect(backend.claimTimes).toHaveLength(1)
  })

  it('fills every free slot when a later wake succeeds first', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    let active = 0
    queue.process(
      't',
      () => {
        active++
        return new Promise(() => {})
      },
      { concurrency: 3 },
    )
    await settle()

    backend.intercept = outage
    for (let i = 0; i < 3; i++) await queue.enqueue('t', i)
    await settle()
    backend.intercept = (claim) => claim()
    backend.push('t')
    await settle()

    expect(active).toBe(3)
  })

  it('leaves no retry armed after shutdown', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {})
    await settle()
    backend.intercept = outage
    backend.push('t')
    await settle()
    backend.resetClaims()

    await queue.shutdown(0)
    expect(vi.getTimerCount()).toBe(0)
    await vi.advanceTimersByTimeAsync(120_000)
    expect(backend.claimTimes).toEqual([])
  })
})

describe('claim backoff (du-yok)', () => {
  const gaps = (times: number[]) => times.slice(1).map((t, i) => t - times[i])

  it('doubles from 1s, stops at 60s, and returns to the poll interval after an empty claim', async () => {
    const backend = new ScriptedBackend()
    queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {})
    backend.intercept = outage

    await vi.advanceTimersByTimeAsync(5000 + 63_000 + 60_000)
    expect(gaps(backend.claimTimes)).toEqual([
      1000, 2000, 4000, 8000, 16000, 32000, 60000,
    ])

    // Symptom: after an outage an idle processor kept polling every 60s.
    backend.intercept = (claim) => claim()
    await vi.advanceTimersByTimeAsync(60_000)
    backend.resetClaims()
    await vi.advanceTimersByTimeAsync(15_000)
    expect(backend.claimTimes).toHaveLength(3)
  })

  it('starts again from 1s after a successful claim', async () => {
    const backend = new ScriptedBackend()
    queue = new JobQueue(backend, silentLogger)
    const parked = gate()
    queue.process('t', () => parked.opened)
    await backend.enqueue('t', 1)
    backend.intercept = outage
    // Claims fail at 5s, 6s and 8s. The next one is due at 12s.
    await vi.advanceTimersByTimeAsync(8000)
    backend.intercept = (claim) => claim()
    await vi.advanceTimersByTimeAsync(4000)

    backend.intercept = outage
    backend.resetClaims()
    parked.open()
    await vi.advanceTimersByTimeAsync(1000)
    expect(gaps(backend.claimTimes)).toEqual([1000])
  })

  it('cuts a long backoff short when a wake proves the backend is healthy', async () => {
    const backend = new ScriptedBackend()
    queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {})
    backend.intercept = outage
    await vi.advanceTimersByTimeAsync(5000 + 63_000)

    backend.intercept = (claim) => claim()
    await queue.enqueue('t', 1)
    await settle()
    backend.resetClaims()
    await vi.advanceTimersByTimeAsync(5000)
    expect(backend.claimTimes).toHaveLength(1)
  })
})

describe('an untyped backend', () => {
  // Symptom: `claimNext: vi.fn()` resolves undefined, which counted as a job.
  // The loop then ran on microtasks alone and froze the process. The claim
  // count is capped here so that a regression fails instead of hanging.
  it('reads an undefined claim as an empty queue', async () => {
    const backend = new PushBackend()
    let claims = 0
    backend.claimNext = async () =>
      (++claims < 50 ? undefined : null) as unknown as null
    queue = new JobQueue(backend, silentLogger)
    queue.process('t', async () => {})
    await settle()

    expect(claims).toBe(1)
  })
})

describe('the reconnect catch-up (du-jjk)', () => {
  // Symptom: after a reconnect a processor with concurrency 5 and 10 waiting
  // jobs ran one job at a time until the next poll.
  it('fills every free slot', async () => {
    const backend = new PushBackend()
    queue = new JobQueue(backend, silentLogger)
    let active = 0
    queue.process(
      't',
      () => {
        active++
        return new Promise(() => {})
      },
      { concurrency: 5 },
    )
    await settle()
    // Straight to the backend: these jobs landed while the stream was down.
    for (let i = 0; i < 10; i++) await backend.enqueue('t', i)

    backend.push('')
    await settle()

    expect(active).toBe(5)
  })
})
