/**
 * One completed step precedes a timed-out step. A resumed attempt reads
 * the first step and records its own result for the second step. The first
 * callback is deliberately non-cancellable and may finish on either side
 * of the retry. Its outcome must leave the journal unchanged.
 */
import { isDeepStrictEqual } from 'node:util'

import { oracleProperty, pass, violation } from '@tanstack/oracles'
import * as fc from 'fast-check'
import { vi } from 'vitest'

import { testOrchestration } from '../src/testing/index'

type LateOrder = 'before retry' | 'during retry' | 'after retry'
const histories = fc.record({
  deadlineMs: fc.integer({ min: 3, max: 12 }),
  retryGapMs: fc.integer({ min: 2, max: 8 }),
  retryWorkMs: fc.integer({ min: 2, max: 8 }),
  lateOrder: fc.constantFrom<LateOrder>('before retry', 'during retry', 'after retry'),
  oldRejects: fc.boolean(),
  useCustomKey: fc.boolean(),
})
type History = ReturnType<typeof histories.generate>['value']
const prepare = { name: 'prepare', result: 'prepared' }
const retried = { name: 'effect', result: 'retry value' }
const eventOrders: Record<LateOrder, string[]> = {
  'before retry': ['old callback settled', 'retry started', 'retry committed'],
  'during retry': ['retry started', 'old callback settled', 'retry committed'],
  'after retry': ['retry started', 'retry committed', 'old callback settled'],
}

oracleProperty({
  id: 'step-timeout-replay-keeps-the-retry-result',
  law: {
    statement: 'Resuming after a retryable step timeout reuses saved steps and the timed-out step key. Only the successful retry supplies the result for that journal entry.',
    authority: 'docs/orchestrator-spec.md sections 5, 7.2 and 9, append on success, cooperative timeout, and a stable idempotency key on resume.',
    limits: 'Two sequential steps, one timeout and one successful retry, and no injected lease or journal failure.',
  },
  owns: ['src/orchestrator/context.ts#buildContext', 'src/orchestrator/context.ts#runWithTimeout'],
  histories: {
    arbitrary: histories,
    fixedSeeds: [26061, 44321],
    runs: 64,
    states: ['before retry', 'during retry', 'after retry'],
    constructed: (['before retry', 'during retry', 'after retry'] as const).map((lateOrder) => ({
      name: `old callback settles ${lateOrder}`,
      enters: [lateOrder],
      build: (base: History): History => ({ ...base, lateOrder }),
    })),
    fixed: [{
      name: 'old callback finishes after retry commits',
      history: {
        deadlineMs: 4, retryGapMs: 2, retryWorkMs: 2, lateOrder: 'after retry',
        oldRejects: false, useCustomKey: false,
      },
    }],
  },
  reached: (_history, trace) => {
    const final = trace.find(({ checkpoint }) => checkpoint === 'after-late-settlement')?.value as
      { events?: string[] } | undefined
    return Object.entries(eventOrders)
      .filter(([, events]) => isDeepStrictEqual(events, final?.events))
      .map(([order]) => order)
  },
  model: ({ lateOrder, useCustomKey }) => {
    const events = eventOrders[lateOrder]
    const key = useCustomKey ? 'custom-effect' : 'timeout-job:1:effect'
    return {
      'after-timeout': { first: 'StepTimeout', journal: [prepare], prepareCalls: 1 },
      'after-retry': { second: 'returned', journal: [prepare, retried], bodyResults: ['retry value'] },
      'after-late-settlement': { journal: [prepare, retried], events, keys: [key, key], prepareCalls: 1 },
    }
  },
  driver: async (history, observe) => {
    vi.useFakeTimers()
    try {
      const { deadlineMs, retryGapMs, retryWorkMs, lateOrder, oldRejects, useCustomKey } = history
      const retryStart = deadlineMs + retryGapMs
      const work = Math.min(retryWorkMs, deadlineMs - 1)
      const retryFinish = retryStart + work
      const oldFinish = {
        'before retry': deadlineMs + 1,
        'during retry': retryStart + 1,
        'after retry': retryFinish + 1,
      }[lateOrder]
      const events: string[] = []
      const keys: string[] = []
      const bodyResults: string[] = []
      let prepareCalls = 0
      let first = 'pending'
      let second = 'pending'
      const flow = testOrchestration(async (job, ctx) => {
        const firstAttempt = job.attempt === 1
        await ctx.step('prepare', async () => {
          prepareCalls++
          return 'prepared'
        })
        const value = await ctx.step('effect', ({ idempotencyKey }) => {
          keys.push(idempotencyKey)
          return new Promise<string>((resolve, reject) => {
            if (firstAttempt) {
              setTimeout(() => {
                events.push('old callback settled')
                if (oldRejects) reject(new Error('late rejection'))
                else resolve('late value')
              }, oldFinish)
            } else {
              setTimeout(() => resolve('retry value'), work)
            }
          })
        }, useCustomKey ? { idempotencyKey: 'custom-effect' } : undefined)
        bodyResults.push(value)
      }, { jobId: 'timeout-job', stepTimeoutMs: deadlineMs })
      const records = () => flow.steps.map(({ name, result }) => ({ name, result }))
      const firstRun = flow.run().then(
        () => { first = 'returned' },
        (err: unknown) => { first = err instanceof Error ? err.name : String(err) },
      )
      await vi.advanceTimersByTimeAsync(0)
      await vi.advanceTimersByTimeAsync(deadlineMs)
      observe('after-timeout', { first, journal: records(), prepareCalls })
      await vi.advanceTimersByTimeAsync(retryGapMs)
      events.push('retry started')
      const secondRun = flow.resume().then(
        () => {
          events.push('retry committed')
          second = 'returned'
        },
        (err: unknown) => { second = err instanceof Error ? err.name : String(err) },
      )
      await vi.advanceTimersByTimeAsync(0)
      await vi.advanceTimersByTimeAsync(work)
      observe('after-retry', { second, journal: records(), bodyResults: [...bodyResults] })
      await vi.advanceTimersByTimeAsync(Math.max(deadlineMs, oldFinish - retryFinish) + 1)
      observe('after-late-settlement', { journal: records(), events, keys, prepareCalls })
      if (first !== 'pending') await firstRun
      if (second !== 'pending') await secondRun
    } finally {
      vi.useRealTimers()
    }
  },
  check: (_history, observations, expected) => {
    for (const { checkpoint, value } of observations) {
      const predicted = expected[checkpoint as keyof typeof expected]
      if (!isDeepStrictEqual(value, predicted)) {
        return violation(checkpoint, 'the resumed workflow diverges from the journal model', 'retry owns its journal result', {
          expected: predicted, actual: value,
        })
      }
    }
    return pass
  },
  calibrations: [{
    name: 'substitute the late callback value for the retry',
    law: 'retry owns its journal result',
    history: { fixed: 'old callback finishes after retry commits' },
    corrupt: (observations) => observations.map((observation) => observation.checkpoint === 'after-late-settlement'
      ? { ...observation, value: { ...(observation.value as object), journal: [prepare, { name: 'effect', result: 'late value' }] } }
      : observation),
  }],
})
