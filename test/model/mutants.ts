/**
 * Deliberately broken backends. The property harness must fail each of them:
 * all three passed the first version of the harness (du-gqy).
 */
import { DummyBackend } from '../../src/backends/DummyBackend'
import type { CompleteJobResult, EnqueueOptions, Job } from '../../src/types'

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
