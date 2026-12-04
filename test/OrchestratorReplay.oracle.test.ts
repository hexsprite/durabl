/**
 * Once an `octx.step()` result reaches the journal, resume owes the caller
 * that value and skips the callback. This oracle owns the replay path in
 * `src/orchestrator/context.ts#step` and the journal's result encoding.
 *
 * ```ts
 * await ctx.step('load', loadRecord) // → the saved record on replay
 * await ctx.step('send', sendEmail) // → undefined on replay when sendEmail returned void
 * // Both callbacks are skipped when the steps are already journaled.
 * ```
 *
 * A literal `{ __durablVoid: true }` is data a caller can return. It needs
 * to survive the same round trip as any other object, even though the
 * journal has historically used that shape for void steps.
 *
 * The README promises the cached result on resume and says a completed step
 * is skipped. The orchestrator spec allows BSON-serializable plain objects
 * and top-level void. For every supported result that was saved and left
 * intact, replay resolves to that value. For every replay of a journaled
 * step, the callback runs zero additional times.
 *
 * The inputs give the model the results in call order. The driver crashes
 * after the last append and records each subsequent result and callback.
 * It also starts from older journal records to check the reader independently
 * of today's writer.
 * Guaranteed histories cover void, the sentinel-shaped object, additional
 * fields, nested values, and repeated retries. A missing or wrong result
 * breaks the first law. An extra callback breaks the second.
 *
 * Histories exercise the shared step machine over an in-memory journal,
 * with one to six steps, up to three retries, and small BSON values. Calls
 * keep their names and results across attempts. Mongo persistence, failed
 * appends, and callers editing returned values need separate evidence.
 */
import { types } from 'node:util'

import { differs, oracleProperty, pass } from '@tanstack/oracles'
import type { GeneratedHistories, Observation } from '@tanstack/oracles'
import * as fc from 'fast-check'

import { DummyBackend } from '../src/backends/DummyBackend'
import { buildContext } from '../src/orchestrator/context'
import type { OrchestratorContext } from '../src/orchestrator/types'
import { testOrchestration } from '../src/testing'

type StepData = null | boolean | number | string | Date | StepData[] |
  { [key: string]: StepData }
type StepResult = StepData | undefined

interface History {
  results: StepResult[]
  retries: number
  existingJournal: boolean
}

const strings = fc.string({ unit: 'binary', maxLength: 24 })
const keys = strings.filter((key) => !key.includes('\0'))
const scalar: fc.Arbitrary<StepData> = fc.oneof(
  fc.constant(null), fc.boolean(), fc.double(), strings, fc.date({ noInvalidDate: true }),
)

// Dense arrays and acyclic BSON objects have a three-level nesting budget.
// A NUL in a document key and nested undefined are outside this grammar.
function data(depth: number): fc.Arbitrary<StepData> {
  if (depth === 0) return scalar
  const child = data(depth - 1)
  return fc.oneof(
    scalar,
    fc.array(child, { maxLength: 4 }),
    fc.dictionary(keys, child, { maxKeys: 4 }),
  )
}

const result = fc.oneof(
  fc.constant(undefined),
  data(3),
  fc.record({ __durablVoid: fc.boolean() }),
  fc.record({ __durablVoid: fc.boolean(), payload: data(2) }),
)

// The old format represents genuine void with the bare marker. A marked
// object from that format can be recognized when it carries other data.
const legacyResult = fc.oneof(
  fc.constant(undefined),
  scalar,
  fc.record({ __durablVoid: fc.boolean(), payload: data(2) }),
  fc.record({ payload: data(2) }),
)

const retries = fc.integer({ min: 1, max: 3 })
const histories: GeneratedHistories<History> = {
  arbitrary: fc.oneof(
    fc.record({ results: fc.array(result, { minLength: 1, maxLength: 6 }), retries, existingJournal: fc.constant(false) }),
    fc.record({ results: fc.array(legacyResult, { minLength: 1, maxLength: 6 }), retries, existingJournal: fc.constant(true) }),
  ),
  fixedSeeds: [67103],
  runs: 100,
  states: [
    'void result', 'literal marker', 'marker with fields', 'nested result',
    'multiple retries', 'existing journal',
  ],
  fixed: [
    { name: 'saved number', history: { results: [42], retries: 1, existingJournal: false } },
    {
      name: 'smallest void collision',
      history: { results: [{ __durablVoid: true }], retries: 1, existingJournal: false },
    },
  ],
  constructed: [
    {
      name: 'saved void and marker side by side',
      enters: ['void result', 'literal marker'],
      build: (base): History => ({
        ...base,
        existingJournal: false,
        results: [undefined, { __durablVoid: true }, ...base.results.slice(0, 2)],
      }),
    },
    {
      name: 'marker with data and a nearby false flag',
      enters: ['marker with fields'],
      build: (base): History => ({
        ...base,
        existingJournal: false,
        results: [{ __durablVoid: true, payload: base.retries }, { __durablVoid: false }],
      }),
    },
    {
      name: 'nested marker and BSON boundaries',
      enters: ['nested result'],
      build: (base): History => ({
        ...base,
        existingJournal: false,
        results: [[{ __durablVoid: true }], { inner: { __durablVoid: true } }, -0, new Date(0), base.results[0]],
      }),
    },
    {
      name: 'retry the same journal twice',
      enters: ['multiple retries'],
      build: (base): History => ({ ...base, retries: 2 }),
    },
    {
      name: 'existing journal includes void and objects with data',
      enters: ['existing journal', 'void result', 'marker with fields'],
      build: (base): History => ({
        ...base,
        existingJournal: true,
        results: [undefined, { __durablVoid: true, payload: base.retries }, { payload: 'kept' }, null],
      }),
    },
  ],
}

function reached({ results, retries, existingJournal }: History, trace: ReadonlyArray<Observation>): string[] {
  if (!trace.some(({ checkpoint }) => checkpoint === 'value')) return []

  const states = []
  if (existingJournal) states.push('existing journal')
  if (retries > 1) states.push('multiple retries')
  if (results.includes(undefined)) states.push('void result')
  if (results.some(Array.isArray)) states.push('nested result')
  for (const value of results) {
    if (value && typeof value === 'object' && '__durablVoid' in value && value.__durablVoid === true) {
      const state = Object.keys(value).length === 1 ? 'literal marker' : 'marker with fields'
      states.push(state)
    }
  }
  return states
}

// Tag dates, arrays, and objects distinctly so an object containing a date
// and an object representing a number of milliseconds compare differently.
function resultData(value: StepResult): unknown {
  if (types.isDate(value)) return { date: value.getTime() }
  if (Array.isArray(value)) return { array: value.map(resultData) }
  if (value !== null && typeof value === 'object') {
    return { object: Object.fromEntries(Object.entries(value).map(([key, child]) => [key, resultData(child)])) }
  }
  return value
}

async function drive(
  { results, retries, existingJournal }: History,
  observe: (checkpoint: string, value: unknown) => void,
) {
  const steps = results.map((result, index) => ({
    name: index === results.length - 1 ? 'checkpoint' : 'read',
    result,
  }))
  const visit = async (ctx: OrchestratorContext, replaying: boolean) => {
    for (const [index, step] of steps.entries()) {
      const value = await ctx.step(step.name, async () => {
        if (replaying) observe('callback', index)
        return structuredClone(step.result)
      })
      if (replaying) observe('value', resultData(value))
    }
  }

  try {
    if (existingJournal) {
      await replayExistingJournal(steps, retries, visit)
    } else {
      const flow = testOrchestration((job, ctx) => visit(ctx, job.attempt > 1))
      await flow.crashAfter('checkpoint')
      for (let attempt = 0; attempt < retries; attempt++) await flow.resume()
    }
  } catch (error) {
    observe('error', error)
  }
}

async function replayExistingJournal(
  steps: ReadonlyArray<{ name: string; result: StepResult }>,
  retries: number,
  visit: (ctx: OrchestratorContext, replaying: boolean) => Promise<void>,
) {
  const backend = new DummyBackend()
  const job = await backend.claimOrEnqueue('replay', null)
  if (!job?.claimToken) throw new Error('Expected an active claim for the existing journal')
  const claimToken = job.claimToken
  try {
    for (const [seq, { name, result }] of steps.entries()) {
      await backend.appendStep(job.id, claimToken, {
        seq,
        name,
        result: result === undefined ? { __durablVoid: true } : structuredClone(result),
        ts: new Date(0),
      })
    }
    const records = await backend.readSteps(job.id)
    for (let attempt = 0; attempt < retries; attempt++) {
      const ctx = buildContext({
        journal: backend,
        job,
        claimToken,
        log: () => {},
        steps: records,
        stepTimeoutMs: 0,
        runController: new AbortController(),
      })
      await visit(ctx, true)
    }
  } finally {
    await job.complete()
  }
}

function valuesAt(trace: ReadonlyArray<Observation>, checkpoint: string): unknown[] {
  return trace.filter((entry) => entry.checkpoint === checkpoint).map(({ value }) => value)
}

const authority = 'README.md, Durable orchestration, and docs/orchestrator-spec.md, Step result serialization. Decision by Jordan Baker (GitHub hexsprite) on December 3, 2026.'
const limits = 'Small BSON values and completed appends over in-memory journals, with stable names and intact results.'

oracleProperty({
  id: 'orchestrator-replay-saved-values',
  law: {
    statement: 'For every supported result that was saved and left intact, replay resolves to that value.',
    authority,
    limits,
  },
  owns: ['src/journal/serialize.ts#toStored', 'src/journal/serialize.ts#fromStored'],
  histories,
  reached,
  driver: drive,
  // Each retry owes the same sequence of results, derived from the plan.
  model: ({ results, retries }) => Array.from({ length: retries }, () => results.map(resultData)).flat(),
  check: (_plan, trace, expected) =>
    differs('replay', 'saved values', valuesAt(trace, 'error'), [], 'replay must resolve') ??
    differs('replay', 'saved values', valuesAt(trace, 'value'), expected) ?? pass,
  calibrations: [{
    name: 'replace the saved value with undefined',
    law: 'saved values',
    history: { fixed: 'saved number' },
    corrupt: (trace) => trace.map((entry) => entry.checkpoint === 'value' ? { ...entry, value: undefined } : entry),
  }],
})

oracleProperty({
  id: 'orchestrator-replay-skips-callbacks',
  law: {
    statement: 'For every replay of a journaled step, the callback runs zero additional times.',
    authority,
    limits,
  },
  owns: ['src/orchestrator/context.ts#step'],
  histories,
  reached,
  driver: drive,
  // Every callback in this plan has finished by the time the process resumes.
  model: () => [],
  check: (_plan, trace, expected) =>
    differs('replay', 'skip journaled callbacks', valuesAt(trace, 'callback'), expected) ?? pass,
  calibrations: [{
    name: 'repeat the callback for the saved step',
    law: 'skip journaled callbacks',
    history: { fixed: 'saved number' },
    corrupt: (trace) => [...trace, { checkpoint: 'callback', value: 0 }],
  }],
})
