/**
 * Deliberately broken backends. The property harness must fail each of them:
 * all three passed the first version of the harness (du-gqy).
 */
import { DummyBackend } from '../../src/backends/DummyBackend'
import { DedupeScopeConflictError } from '../../src/types'
import type { CompleteJobResult, EnqueueOptions, FailJobResult, Job } from '../../src/types'

/** Reports success for every second enqueue, then forgets the job. */
export class LosesEverySecondJob extends DummyBackend {
  private accepted = 0

  override async enqueue(
    type: string,
    data: unknown,
    options: EnqueueOptions = {},
  ): Promise<string | null> {
    const id = await super.enqueue(type, data, options)
    if (id !== null && ++this.accepted % 2 === 0) this.jobs.pop()
    return id
  }
}

/** Serves the least urgent job first (lower number means more urgent). */
export class ReversesPriority extends DummyBackend {
  override async claimNext<T>(type: string): Promise<Job<T> | null> {
    const flip = () => this.jobs.forEach((job) => (job.priority = -job.priority))
    flip()
    const claimed = await super.claimNext<T>(type)
    flip()
    return claimed && { ...claimed, priority: -claimed.priority }
  }
}

/** Acknowledges `complete()` and writes nothing. */
export class CompleteWritesNothing extends DummyBackend {
  override async complete(): Promise<CompleteJobResult> {
    return { status: 'completed' }
  }
}

/** Claims a follower while another run still holds its dedupe key. */
export class ClaimsAHeldKey extends DummyBackend {
  override async claimNext<T>(type: string): Promise<Job<T> | null> {
    const held = this.jobs
      .filter((job) => job.status === 'active')
      .map((job) => ({ job, key: job.dedupeKey }))
    held.forEach(({ job }) => (job.dedupeKey = undefined))
    const claimed = await super.claimNext<T>(type)
    held.forEach(({ job, key }) => (job.dedupeKey = key))
    return claimed
  }
}

/** A repeated `fail()` reports the miss, then moves the job anyway. */
export class RepeatedFailWritesAgain extends DummyBackend {
  override async fail(jobId: string, reason: string, claimToken?: string): Promise<FailJobResult> {
    const result = await super.fail(jobId, reason, claimToken)
    const job = this.jobs.find((j) => j.id === jobId)
    if (job && (result.status === 'already-terminal' || result.status === 'lease-lost')) {
      job.runAt = new Date(Date.now() + 60_000)
      job.failReason = reason
    }
    return result
  }
}

/** A repeated `complete()` reports the miss, then re-stamps `completedAt`. */
export class RepeatedCompleteRestamps extends DummyBackend {
  override async complete(jobId: string, claimToken?: string): Promise<CompleteJobResult> {
    const result = await super.complete(jobId, claimToken)
    const job = this.jobs.find((j) => j.id === jobId)
    if (job?.status === 'completed' && result.status === 'already-terminal') {
      job.completedAt = new Date()
    }
    return result
  }
}

/** Reports a dedupe scope conflict as a plain duplicate. */
export class HidesScopeConflicts extends DummyBackend {
  override async enqueue(
    type: string,
    data: unknown,
    options: EnqueueOptions = {},
  ): Promise<string | null> {
    try {
      return await super.enqueue(type, data, options)
    } catch (err) {
      if (err instanceof DedupeScopeConflictError) return null
      throw err
    }
  }
}
