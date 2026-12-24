/**
 * Version-gate suite.
 *
 * The behaviour under test is ordering: during a rolling deploy an older
 * process can boot beside a newer one, and its unconditional startup work
 * (indexes, validators, migrations) would otherwise re-apply an older schema
 * over the newer one. The gate must let the newest version through and turn
 * the older one into a no-op.
 *
 * The identical-version case is asserted as *both run* on purpose — the gate
 * is a skip, not a lock (see `src/versionGate.ts`). If that ever becomes
 * exclusion, this test is the one that should fail and force the decision.
 */
import { promises as fs } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import type { Collection, Db } from 'mongodb'
import { afterAll, afterEach, beforeEach, describe, expect, it } from 'vitest'

import {
  buildTimestampFromFile,
  createVersionGate,
  runIfNewestVersion,
} from '../src/versionGate'
import type { VersionGateDoc } from '../src/versionGate'
import type { Logger } from '../src/logger'

import { closeMongo, getMongo, uniqueCollectionName } from './mongoHelper'

const OLD = new Date('2026-01-01T00:00:00.000Z')
const NEW = new Date('2026-02-01T00:00:00.000Z')

interface CapturingLogger extends Logger {
  warnings: unknown[]
}

/** Silent logger that keeps the warn payloads so skips can be asserted. */
function capturingLogger(warnings: unknown[] = []): CapturingLogger {
  return {
    debug: () => {},
    info: () => {},
    warn: (objOrMsg: unknown) => {
      warnings.push(objOrMsg)
    },
    error: () => {},
    child: () => capturingLogger(warnings),
    warnings,
  }
}

function deferred() {
  let resolve!: () => void
  let reject!: (err: Error) => void
  const promise = new Promise<void>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

describe('version gate', () => {
  let db: Db
  let collectionName: string
  let collection: Collection<VersionGateDoc>

  beforeEach(async () => {
    ;({ db } = await getMongo())
    collectionName = uniqueCollectionName('versionGates')
    collection = db.collection<VersionGateDoc>(collectionName)
  })

  afterEach(async () => {
    await collection.drop().catch(() => {
      /* collection may never have been created */
    })
  })

  afterAll(async () => {
    await closeMongo()
  })

  const gateFor = (version: number | Date, revision?: string) =>
    createVersionGate({
      db,
      collectionName,
      version,
      revision,
      logger: capturingLogger(),
    })

  it('runs hooks and records the version on a first-ever boot', async () => {
    const gate = gateFor(OLD, 'sha-old')
    let ran = 0
    gate(async () => {
      ran += 1
    })

    const result = await gate.run()

    expect(result).toMatchObject({
      ran: true,
      previousVersion: null,
      hooksRun: 1,
    })
    expect(ran).toBe(1)
    const row = await collection.findOne({ _id: 'default' })
    expect(row?.version).toBe(OLD.getTime())
    expect(row?.revision).toBe('sha-old')
  })

  it('runs hooks and advances the record when the version is newer', async () => {
    await gateFor(OLD, 'sha-old').run()

    const gate = gateFor(NEW, 'sha-new')
    let ran = 0
    gate(async () => {
      ran += 1
    })
    const result = await gate.run()

    expect(result.ran).toBe(true)
    expect(result.previousVersion).toBe(OLD.getTime())
    expect(ran).toBe(1)
    const row = await collection.findOne({ _id: 'default' })
    expect(row?.version).toBe(NEW.getTime())
    expect(row?.revision).toBe('sha-new')
  })

  it('skips hooks and leaves the record alone when the version is older', async () => {
    await gateFor(NEW, 'sha-new').run()

    const logger = capturingLogger()
    const gate = createVersionGate({
      db,
      collectionName,
      version: OLD,
      revision: 'sha-old',
      logger,
    })
    let ran = 0
    gate(async () => {
      ran += 1
    })
    const result = await gate.run()

    expect(result).toMatchObject({ ran: false, hooksRun: 0 })
    expect(result.previousVersion).toBe(NEW.getTime())
    expect(ran).toBe(0)
    // The newer process's record survives the older process's boot.
    const row = await collection.findOne({ _id: 'default' })
    expect(row?.version).toBe(NEW.getTime())
    expect(row?.revision).toBe('sha-new')
    expect(logger.warnings).toHaveLength(1)
    expect(logger.warnings[0]).toMatchObject({
      version: OLD.getTime(),
      previousVersion: NEW.getTime(),
      previousRevision: 'sha-new',
    })
  })

  it('lets both processes run when the versions are identical', async () => {
    // Documented gap: skip, not lock. Hooks must be idempotent.
    let ran = 0
    for (const _ of [1, 2]) {
      const gate = gateFor(OLD)
      gate(async () => {
        ran += 1
      })
      const result = await gate.run()
      expect(result.ran).toBe(true)
    }

    expect(ran).toBe(2)
    const row = await collection.findOne({ _id: 'default' })
    expect(row?.version).toBe(OLD.getTime())
  })

  it('records the newest version when two boots race the compare-and-swap', async () => {
    const older = gateFor(OLD, 'sha-old')
    const newer = gateFor(NEW, 'sha-new')
    newer(async () => {})

    // The older boot runs or skips, depending on who claims first. The newer
    // one always runs, and the record always ends on it.
    const [, b] = await Promise.all([older.run(), newer.run()])

    expect(b.ran).toBe(true)
    const row = await collection.findOne({ _id: 'default' })
    expect(row?.version).toBe(NEW.getTime())
    expect(row?.revision).toBe('sha-new')
    expect(await collection.countDocuments()).toBe(1)
  })

  // du-6dw: the version was recorded only after the hooks, so an older process
  // that booted while a newer one was still migrating passed the check and
  // re-applied its older schema last.
  describe('overlapping boots', () => {
    /** Starts a gate whose hook stays open until `finish` or `fail`. */
    async function startSlowBoot(version: number, revision?: string) {
      const gate = gateFor(version, revision)
      const entered = deferred()
      const hook = deferred()
      gate(async () => {
        entered.resolve()
        await hook.promise
      })
      const result = gate.run()
      // Avoids an unhandled rejection before the test awaits the result.
      result.catch(() => {})
      await entered.promise
      return { result, finish: hook.resolve, fail: hook.reject }
    }

    function countingGate(version: number, warnings: unknown[] = []) {
      const gate = createVersionGate({
        db,
        collectionName,
        version,
        logger: capturingLogger(warnings),
      })
      const calls = { count: 0 }
      gate(async () => {
        calls.count += 1
      })
      return { gate, calls }
    }

    const recorded = () => collection.findOne({ _id: 'default' })

    it('skips an older boot while newer hooks are still running', async () => {
      await gateFor(1).run()
      const v3 = await startSlowBoot(3)

      const v2 = countingGate(2)
      expect(await v2.gate.run()).toMatchObject({
        ran: false,
        previousVersion: 3,
        hooksRun: 0,
      })
      expect(v2.calls.count).toBe(0)

      v3.finish()
      expect(await v3.result).toMatchObject({ ran: true, previousVersion: 1 })
      expect((await recorded())?.version).toBe(3)
    })

    it.each([3, 4])(
      'version %i still runs its hooks after version 3 died mid-hook',
      async (version) => {
        // The hook never settles, so version 3 never finishes or cleans up.
        await startSlowBoot(3)

        const next = countingGate(version)
        expect((await next.gate.run()).ran).toBe(true)
        expect(next.calls.count).toBe(1)
        expect((await recorded())?.version).toBe(version)
      },
    )

    it('stops an older boot before its next hook once a newer one starts', async () => {
      const v2 = gateFor(2)
      let laterHookRan = false
      v2(async () => {
        await gateFor(3).run()
      })
      v2(async () => {
        laterHookRan = true
      })

      expect(await v2.run()).toMatchObject({ ran: false, hooksRun: 1 })
      expect(laterHookRan).toBe(false)
      expect((await recorded())?.version).toBe(3)
    })

    it('warns when a newer version starts during the last hook of an older boot', async () => {
      const warnings: unknown[] = []
      const v2 = createVersionGate({
        db,
        collectionName,
        version: 2,
        logger: capturingLogger(warnings),
      })
      v2(async () => {
        await gateFor(3).run()
      })

      expect(await v2.run()).toMatchObject({ ran: true, hooksRun: 1 })
      expect(warnings).toEqual([
        expect.objectContaining({ version: 2, newerVersion: 3 }),
      ])
    })

    it('puts the previous record back when a hook throws', async () => {
      await gateFor(1, 'sha-1').run()
      const before = await recorded()
      const v3 = await startSlowBoot(3, 'sha-3')
      v3.fail(new Error('migration blew up'))
      await expect(v3.result).rejects.toThrow('migration blew up')

      expect(await recorded()).toEqual(before)
      // A rollback to version 2 can apply its own startup work.
      expect((await countingGate(2).gate.run()).ran).toBe(true)
    })

    it('a failed boot does not take back a newer claim', async () => {
      const v2 = await startSlowBoot(2)
      await gateFor(3).run()
      v2.fail(new Error('late failure'))
      await expect(v2.result).rejects.toThrow('late failure')

      expect((await recorded())?.version).toBe(3)
    })

    // A failed boot put the replaced record back even if a process at the same
    // version had already finished. That erased the success, so an older
    // process then ran its hooks last.
    describe.each([
      { before: 'an older record', seed: () => gateFor(1).run() },
      { before: 'no record', seed: async () => undefined },
    ])('two boots at one version over $before', ({ seed }) => {
      async function expectOlderBootSkips(): Promise<void> {
        const v2 = countingGate(2)
        expect((await v2.gate.run()).ran).toBe(false)
        expect(v2.calls.count).toBe(0)
        expect((await recorded())?.version).toBe(3)
      }

      it('keeps the record of a twin that finished before the throw', async () => {
        await seed()
        const failing = await startSlowBoot(3)
        expect((await countingGate(3).gate.run()).ran).toBe(true)
        failing.fail(new Error('only here'))
        await expect(failing.result).rejects.toThrow('only here')

        await expectOlderBootSkips()
      })

      it('keeps the record while a twin still runs at the throw', async () => {
        await seed()
        const failing = await startSlowBoot(3)
        const twin = await startSlowBoot(3)
        failing.fail(new Error('only here'))
        await expect(failing.result).rejects.toThrow('only here')

        await expectOlderBootSkips()
        twin.finish()
        expect((await twin.result).ran).toBe(true)
        await expectOlderBootSkips()
      })

      it('keeps the record when the twin that joined is the one that throws', async () => {
        await seed()
        const first = await startSlowBoot(3)
        const joined = await startSlowBoot(3)
        joined.fail(new Error('only here'))
        await expect(joined.result).rejects.toThrow('only here')

        await expectOlderBootSkips()
        first.finish()
        await first.result
      })
    })

    it('still puts the record back when a later hook of a lone boot throws', async () => {
      await gateFor(1).run()
      const before = await recorded()
      const v3 = gateFor(3)
      v3(async () => {})
      v3(async () => {
        throw new Error('second hook')
      })
      await expect(v3.run()).rejects.toThrow('second hook')

      expect(await recorded()).toEqual(before)
    })

    // The README lists these. The gate prefers a skipped rollback to an older
    // hook that runs over newer work, and deleting the row is the way out.
    it.each([
      { name: 'two boots at one version overlap and both throw', other: 3 },
      { name: 'two newer versions overlap and both throw', other: 4 },
      { name: 'a boot dies mid-hook, then restarts and throws', other: null },
    ])('locks out a rollback until the row is deleted: $name', async ({ other }) => {
      await gateFor(1).run()
      const first = await startSlowBoot(3)
      const second = await startSlowBoot(other ?? 3)
      for (const boot of other === null ? [second] : [first, second]) {
        boot.fail(new Error('boom'))
        await expect(boot.result).rejects.toThrow('boom')
      }
      expect((await countingGate(2).gate.run()).ran).toBe(false)

      await collection.deleteOne({ _id: 'default' })
      expect((await countingGate(2).gate.run()).ran).toBe(true)
    })

    // 0.6.2 wrote no claim marker, and only after its hooks had finished.
    describe('a record written by 0.6.2', () => {
      const legacy: VersionGateDoc = {
        _id: 'default',
        version: 3,
        revision: 'sha-3',
        updatedAt: new Date(0),
      }
      beforeEach(() => collection.insertOne({ ...legacy }))

      it('skips an older boot', async () => {
        expect((await countingGate(2).gate.run()).ran).toBe(false)
        expect(await recorded()).toEqual(legacy)
      })

      it.each([3, 4])('survives a throwing hook at version %i', async (version) => {
        const boot = await startSlowBoot(version)
        boot.fail(new Error('boom'))
        await expect(boot.result).rejects.toThrow('boom')
        expect(await recorded()).toEqual(legacy)
      })
    })

    it('reports a stored version it cannot compare', async () => {
      await collection.insertOne({
        _id: 'default',
        version: new Date(1) as unknown as number,
        updatedAt: new Date(),
      })
      const v2 = countingGate(2)
      await expect(v2.gate.run()).rejects.toThrow(/gate "default".*number/)
      expect(v2.calls.count).toBe(0)
    })
  })

  it('never moves the record backward when the older boot writes last', async () => {
    const older = gateFor(OLD, 'sha-old')
    const newer = gateFor(NEW, 'sha-new')

    // The older process reads before the newer one exists, but is still inside
    // its hooks when the newer one records — so its CAS runs afterwards.
    older(async () => {
      await newer.run()
    })
    await older.run()

    const row = await collection.findOne({ _id: 'default' })
    expect(row?.version).toBe(NEW.getTime())
    expect(row?.revision).toBe('sha-new')
  })

  it('runs hooks in registration order and deduplicates a repeated hook', async () => {
    const order: string[] = []
    const first = async () => {
      order.push('first')
    }
    const gate = gateFor(OLD)
    gate(first)
    gate(async () => {
      order.push('second')
    })
    gate(first) // same reference — registered once

    const result = await gate.run()

    expect(order).toEqual(['first', 'second'])
    expect(result.hooksRun).toBe(2)
  })

  it('propagates a failing hook and does not claim the version', async () => {
    const gate = gateFor(NEW)
    gate(async () => {
      throw new Error('migration blew up')
    })

    await expect(gate.run()).rejects.toThrow('migration blew up')
    expect(await collection.findOne({ _id: 'default' })).toBeNull()
  })

  it('accepts version as a plain epoch-ms number', async () => {
    const gate = createVersionGate({
      db,
      collectionName,
      version: NEW.getTime(),
      logger: capturingLogger(),
    })
    let ran = 0
    gate(async () => {
      ran += 1
    })

    const result = await gate.run()

    expect(result).toMatchObject({ ran: true, version: NEW.getTime() })
    expect(ran).toBe(1)
    const row = await collection.findOne({ _id: 'default' })
    expect(row?.version).toBe(NEW.getTime())
  })

  it('treats a Date and its equivalent epoch-ms number as the same version', async () => {
    // A Date-supplied process must not let a number-supplied process at the
    // identical instant look "newer" (or vice versa) — both forms normalize
    // to the same stored number, so a re-run at the same instant is the
    // documented skip-not-lock case (both run), not a spurious skip or a
    // spurious re-run.
    await gateFor(NEW).run() // Date

    const gate = createVersionGate({
      db,
      collectionName,
      version: NEW.getTime(), // equivalent epoch-ms number
      logger: capturingLogger(),
    })
    let ran = 0
    gate(async () => {
      ran += 1
    })
    const result = await gate.run()

    expect(result.ran).toBe(true)
    expect(result.previousVersion).toBe(NEW.getTime())
    expect(ran).toBe(1)
  })

  it('derives a build version from a file mtime via buildTimestampFromFile', async () => {
    const entrypoint = join(tmpdir(), `durabl-entrypoint-${Date.now()}.js`)
    await fs.writeFile(entrypoint, '// build artifact\n')
    await fs.utimes(entrypoint, NEW, NEW)

    try {
      const version = await buildTimestampFromFile(entrypoint)
      expect(version).toBe(NEW.getTime())

      const gate = createVersionGate({
        db,
        collectionName,
        version,
        logger: capturingLogger(),
      })
      const result = await gate.run()

      expect(result.version).toBe(NEW.getTime())
      const row = await collection.findOne({ _id: 'default' })
      expect(row?.version).toBe(NEW.getTime())
    } finally {
      await fs.rm(entrypoint, { force: true })
    }
  })

  it('keeps separate gateIds independent', async () => {
    await createVersionGate({
      db,
      collectionName,
      gateId: 'web',
      version: NEW,
      logger: capturingLogger(),
    }).run()

    const workers = createVersionGate({
      db,
      collectionName,
      gateId: 'workers',
      version: OLD,
      logger: capturingLogger(),
    })
    let ran = 0
    workers(async () => {
      ran += 1
    })

    // A newer *web* deploy must not gate the *workers* deploy.
    expect((await workers.run()).ran).toBe(true)
    expect(ran).toBe(1)
    expect(await collection.countDocuments()).toBe(2)
  })

  it('runs a single hook through the runIfNewestVersion convenience', async () => {
    let ran = 0
    const first = await runIfNewestVersion(
      { db, collectionName, version: NEW, logger: capturingLogger() },
      async () => {
        ran += 1
      },
    )
    const second = await runIfNewestVersion(
      { db, collectionName, version: OLD, logger: capturingLogger() },
      async () => {
        ran += 1
      },
    )

    expect(first.ran).toBe(true)
    expect(second.ran).toBe(false)
    expect(ran).toBe(1)
  })
})
