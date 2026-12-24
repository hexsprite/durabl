/**
 * The property harness must fail a broken backend, and must shrink the failure
 * to a scenario a person can read (du-gqy).
 */
import fc from 'fast-check'
import { describe, expect, it } from 'vitest'

import { DummyBackend } from '../../src/backends/DummyBackend'

import { CompleteWritesNothing, LosesEverySecondJob, ReversesPriority } from './mutants'
import { runScenario, scenarioArb, TYPES, toModelJob } from './scenario'

const check = (make: () => DummyBackend) =>
  fc.check(
    fc.asyncProperty(scenarioArb(), async (steps) => {
      const backend = make()
      await runScenario(backend, steps, async () =>
        TYPES.flatMap((t) => backend.getJobsByType(t)).map(toModelJob),
      )
    }),
    { numRuns: 100, seed: 20260808 },
  )

describe('the property harness catches a broken backend', () => {
  // `longest` is the longest shrunk scenario accepted as readable.
  it.each([
    ['enqueue loses every second job', LosesEverySecondJob, /jobs enqueued but/, 2],
    ['claim priority is reversed', ReversesPriority, /priority of claimed job/, 3],
    ['complete() writes nothing', CompleteWritesNothing, /replayed complete|status: stored active/, 4],
  ])('%s', async (_name, Mutant, message, longest) => {
    const result = await check(() => new Mutant())

    expect(result.failed).toBe(true)
    expect(result.numShrinks).toBeGreaterThan(0)
    expect([...result.counterexample![0]].length).toBeLessThanOrEqual(longest)
    expect((result.errorInstance as Error).message).toMatch(message)
    // The report carries what a replay needs.
    expect(fc.defaultReportMessage(result)).toMatch(/seed: 20260808, path: /)
  })
})
