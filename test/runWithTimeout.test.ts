import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { StepTimeout } from '../src/journal/errors'
import { runWithTimeout } from '../src/orchestrator/context'

// Regression: a step fn that threw synchronously (before returning a promise)
// skipped clearTimeout and the run-signal unchain. The orphaned timer then
// aborted the signal of a step that had already failed, and the run-signal
// listener stayed attached. Found by StepTimeoutOutcome.oracle.test.ts.
describe('runWithTimeout with a synchronously throwing fn', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })
  afterEach(() => {
    vi.useRealTimers()
  })

  const throwsNow = (seen: { signal?: AbortSignal }) => (signal: AbortSignal): Promise<never> => {
    seen.signal = signal
    throw new Error('could not prepare the request')
  }

  it('rejects with the thrown error and never aborts the step signal later', async () => {
    const seen: { signal?: AbortSignal } = {}
    const result = runWithTimeout(throwsNow(seen), 20, 'prepare')

    await expect(result).rejects.toThrow('could not prepare the request')
    await vi.advanceTimersByTimeAsync(100)

    expect(seen.signal?.aborted).toBe(false)
    expect(vi.getTimerCount()).toBe(0)
  })

  it('detaches from the run signal so a later run abort does not reach the failed step', async () => {
    const seen: { signal?: AbortSignal } = {}
    const run = new AbortController()

    await expect(runWithTimeout(throwsNow(seen), 20, 'prepare', run.signal)).rejects.toThrow()
    run.abort()

    expect(seen.signal?.aborted).toBe(false)
  })

  it('rejects instead of throwing, and detaches, when no timeout is set', async () => {
    const seen: { signal?: AbortSignal } = {}
    const run = new AbortController()

    let result: Promise<unknown> | undefined
    expect(() => {
      result = runWithTimeout(throwsNow(seen), 0, 'prepare', run.signal)
    }).not.toThrow()
    await expect(result).rejects.toThrow('could not prepare the request')
    run.abort()

    expect(seen.signal?.aborted).toBe(false)
  })

  it('still times out a fn that never settles', async () => {
    const seen: { signal?: AbortSignal } = {}
    const result = runWithTimeout((signal) => {
      seen.signal = signal
      return new Promise<never>(() => {})
    }, 20, 'hang')
    const settled = expect(result).rejects.toBeInstanceOf(StepTimeout)

    await vi.advanceTimersByTimeAsync(20)
    await settled
    expect(seen.signal?.aborted).toBe(true)
  })
})
