/**
 * The timeout belongs to the unsettled callback. A callback that settles
 * early keeps its result or error and does not receive a timeout abort later.
 * The model compares the scheduled settlement time to the effective deadline.
 */
import { isDeepStrictEqual } from 'node:util'

import { oracleProperty, pass, violation } from '@tanstack/oracles'
import * as fc from 'fast-check'
import { vi } from 'vitest'

import { testOrchestration } from '../src/testing/index'

const histories = fc.record({
  deadlineMs: fc.integer({ min: 1, max: 12 }),
  override: fc.boolean(),
  callback: fc.oneof(
    fc.record({
      kind: fc.constantFrom<'resolve' | 'reject'>('resolve', 'reject'),
      side: fc.constantFrom<'before' | 'after'>('before', 'after'),
      distanceMs: fc.integer({ min: 1, max: 8 }),
    }),
    fc.constant({ kind: 'throw' } as const),
  ),
})
type History = ReturnType<typeof histories.generate>['value']

function settlementTime({ deadlineMs, callback }: History): number {
  if (callback.kind === 'throw') return 0
  return callback.side === 'before'
    ? Math.max(0, deadlineMs - callback.distanceMs)
    : deadlineMs + callback.distanceMs
}

oracleProperty({
  id: 'step-timeout-interrupts-only-unsettled-callbacks',
  law: {
    statement: 'A step whose callback settles before its effective deadline keeps that outcome and receives no timeout abort. An outstanding step gets StepTimeout and an abort signal at its deadline.',
    authority: 'docs/orchestrator-spec.md sections 5 and 7.2, step failure semantics and cooperative per-step timeouts.',
    limits: 'One step, positive integer deadline, no exact-deadline tie and no whole-run cancellation.',
  },
  owns: ['src/orchestrator/context.ts#runWithTimeout'],
  histories: {
    arbitrary: histories,
    fixedSeeds: [26061, 44321],
    runs: 64,
    fixed: [{
      name: 'on-time return control',
      history: {
        deadlineMs: 4, override: false,
        callback: { kind: 'resolve', side: 'before', distanceMs: 2 },
      },
    }],
  },
  model: (history) => {
    const timedOut = settlementTime(history) > history.deadlineMs
    return {
      outcome: timedOut ? 'StepTimeout' : history.callback.kind === 'resolve' ? 'returned' : 'callback failed',
      abortEvents: Number(timedOut),
      signalAborted: timedOut,
      journal: !timedOut && history.callback.kind === 'resolve' ? ['result'] : [],
    }
  },
  driver: async (history, observe) => {
    vi.useFakeTimers()
    try {
      const { deadlineMs, override, callback } = history
      const settlesAt = settlementTime(history)
      const defaultTimeout = override ? deadlineMs + 5 : deadlineMs
      let outcome = 'pending'
      let abortEvents = 0
      let stepSignal: AbortSignal | undefined
      const flow = testOrchestration(async (_job, ctx) => {
        await ctx.step('work', (_keys, signal) => {
          stepSignal = signal
          signal.addEventListener('abort', () => {
            abortEvents++
          }, { once: true })
          if (callback.kind === 'throw') throw new Error('callback failed')
          return new Promise<string>((resolve, reject) => {
            setTimeout(() => {
              if (callback.kind === 'resolve') resolve('result')
              else reject(new Error('callback failed'))
            }, settlesAt)
          })
        }, override ? { timeoutMs: deadlineMs } : undefined)
      }, { stepTimeoutMs: defaultTimeout })
      const attempt = flow.run().then(
        () => { outcome = 'returned' },
        (error: unknown) => {
          outcome = error instanceof Error && error.name === 'Error'
            ? error.message
            : error instanceof Error ? error.name : String(error)
        },
      )
      const report = () => ({
        outcome, abortEvents, signalAborted: stepSignal?.aborted,
        journal: flow.steps.map(({ result }) => result),
      })
      const expectedSettle = Math.min(settlesAt, deadlineMs)
      await vi.advanceTimersByTimeAsync(expectedSettle)
      observe('at-settlement', report())
      await vi.advanceTimersByTimeAsync(Math.max(defaultTimeout, settlesAt) + 1 - expectedSettle)
      observe('after-deadline', report())
      if (outcome !== 'pending') await attempt
    } finally {
      vi.useRealTimers()
    }
  },
  check: (_history, observations, expected) => {
    for (const { checkpoint, value } of observations) {
      if (!isDeepStrictEqual(value, expected)) {
        return violation(checkpoint, 'callback settlement and timeout disagree', 'timeout follows callback lifetime', {
          expected, actual: value,
        })
      }
    }
    return pass
  },
  calibrations: [{
    name: 'fire a timeout abort after a successful step',
    law: 'timeout follows callback lifetime',
    history: { fixed: 'on-time return control' },
    corrupt: (observations) => observations.map((observation) => observation.checkpoint === 'after-deadline'
      ? { ...observation, value: { ...(observation.value as object), abortEvents: 1, signalAborted: true } }
      : observation),
  }],
})
