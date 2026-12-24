/**
 * Version gate — run startup work only when this process carries the newest
 * version.
 *
 * A rolling deploy (Fly, k8s, anything that overlaps machines) can run two
 * processes at different versions at the same time. Startup work that runs
 * unconditionally on every boot — index creation, `collMod` validators,
 * migrations — is therefore re-applied by whichever process happens to boot
 * last, and an OLDER process coming up beside a newer one silently reverts
 * the newer schema. Rolling deploys are the motivating case, but the same
 * shape shows up anywhere several processes race to apply startup work and
 * only the one carrying the newest version should win.
 *
 * The gate records the newest version that has started its hooks in a
 * singleton Mongo document and skips the hooks when the booting process is
 * behind it.
 *
 * ```typescript
 * const runIfNewest = createVersionGate({
 *   db,
 *   version: await buildTimestampFromFile(),
 * })
 *
 * runIfNewest(async () => { await reconcileIndexes() })
 * runIfNewest(async () => { await runMigrations() })
 *
 * await runIfNewest.run() // once, at the end of startup
 * ```
 *
 * ## Claim first, then run
 *
 * The version is recorded before the hooks run, so an older process that boots
 * while they run is already behind the record and skips. The record is checked
 * again before each hook, so an older process that started first stops at its
 * next hook. A hook that is already running cannot be stopped: it can still
 * finish after a newer version's hooks. `run()` logs a warning when a newer
 * version claimed the gate during its last hook.
 *
 * The claim never blocks an equal or newer version, so a process that dies
 * mid-hook needs no cleanup and no expiry. Older versions stay blocked after
 * such a death, because the newer hooks may have run in part. A hook that
 * throws is different: that process is alive, so it puts back the record it
 * replaced and a rollback can run its own hooks. It leaves the record alone if
 * another process at the same version has joined, because that one may still
 * be running its hooks or may have finished them.
 *
 * ## Skip, not lock — a deliberate gap
 *
 * Two processes carrying the *identical* version both run the hooks; nothing
 * serialises them. That is by design. The problem being solved is ordering
 * (an old version must not undo a newer one's work), not exclusion, and
 * registered hooks are required to be idempotent regardless — they run on
 * every boot of the newest version anyway. durabl has lease primitives that
 * could add exclusion, but a lock on the startup path is a new way to hang a
 * boot, so it is not taken by default.
 *
 * ## Choosing a version
 *
 * `version` is required and must be an ordered value: a number or a `Date`.
 * {@link buildTimestampFromFile} gives you the mtime of the server bundle as
 * epoch milliseconds — cheap, monotonic per deploy, and needs no build-time
 * codegen — but any monotonically increasing value works: a CI run number, an
 * incrementing build number, a timestamp stamped at build time. Pass
 * `revision` to record a git SHA or image digest alongside it for debugging;
 * `revision` is metadata only and is never compared, because it is not
 * ordered.
 *
 * Prior art: `deathandmayhem/jolly-roger`, `imports/server/runIfLatestBuild.ts`.
 */
import { randomUUID } from 'node:crypto'
import { promises as fs } from 'node:fs'

import type { Collection, Db } from 'mongodb'

import { defaultLogger, type Logger } from './logger'

/** Singleton document recording the newest version that started its hooks. */
export interface VersionGateDoc {
  _id: string
  /** Version of the newest process to start its startup hooks, as epoch ms. */
  version: number
  /** Caller-supplied build identity (git SHA, image digest), if any. */
  revision?: string
  /** When the row was last moved forward. Diagnostics only. */
  updatedAt: Date
  /**
   * Internal. Names the run that moved the row to this version. Cleared when
   * another process at the same version joins. Absent on rows from 0.6.2.
   */
  claimId?: string
}

export interface VersionGateOptions {
  /** Database handle from a connected `MongoClient`. */
  db: Db
  /**
   * This process's version. A number is epoch milliseconds; a `Date` is
   * converted to epoch milliseconds on entry — see the module doc comment
   * for why only one numeric form is ever stored or compared.
   */
  version: number | Date
  /** Collection holding the singleton row. Default: `'versionGates'`. */
  collectionName?: string
  /** `_id` of the singleton row. Default: `'default'`. */
  gateId?: string
  /** Build identity recorded alongside the version (git SHA, image digest). */
  revision?: string
  /** Injectable logger. Default: console. */
  logger?: Logger
}

export interface VersionGateResult {
  /**
   * Did every hook run? `false` means a newer version claimed the gate before
   * this process finished. `hooksRun` is above zero if that happened midway.
   */
  ran: boolean
  /** The version this process resolved for itself, as epoch ms. */
  version: number
  /** The version already on record, or `null` when this is the first boot. */
  previousVersion: number | null
  /** How many registered hooks were executed. */
  hooksRun: number
}

export interface VersionGate {
  /**
   * Register a hook to run at {@link VersionGate.run}, but only if this
   * process carries the newest version. Hooks run in registration order;
   * registering the same function reference twice registers it once.
   */
  (hook: () => Promise<void>): void
  /**
   * If this process's version is the newest seen, record it, then run the
   * registered hooks. Stops before the next hook if a newer version starts.
   *
   * A throwing hook propagates, so the boot fails loudly. The record this
   * process replaced is put back, unless another process at the same version
   * joined or a newer one took over.
   */
  run(): Promise<VersionGateResult>
}

/** Mongo's unique-index violation, across driver/server error shapes. */
function isDuplicateKeyError(err: unknown): boolean {
  if (!(err instanceof Error)) return false
  const { code } = err as { code?: unknown }
  return code === 11000 || err.message.includes('E11000')
}

/**
 * Normalize `version` to epoch milliseconds immediately, before any
 * comparison or write.
 *
 * MongoDB compares across BSON types by type bracketing, not by value: a
 * `$lt` guard mixing a stored `Date` and a supplied `number` (or vice versa)
 * would not compare the way a caller expects, because every value of one
 * BSON type sorts against every value of the other by type, not by the
 * instant each one names. Storing and comparing a single numeric type keeps
 * the CAS guard `{ _id: gateId, version: { $lt: ours } }` correct regardless
 * of which form — `number` or `Date` — the caller passed in.
 */
function normalizeVersion(name: string, version: number | Date): number {
  const ms = typeof version === 'number' ? version : version.getTime()
  if (!Number.isFinite(ms)) {
    throw new Error(
      `VersionGateOptions.${name} must be a finite number (epoch milliseconds) or a valid Date, got ${ms}`,
    )
  }
  return ms
}

/**
 * Stat `path` and return its mtime as epoch milliseconds. Convenience for
 * driving {@link VersionGateOptions.version} from a build artifact's
 * filesystem timestamp instead of a CI-supplied identity.
 *
 * Defaults to `process.argv[1]`, the running entrypoint.
 */
export async function buildTimestampFromFile(path?: string): Promise<number> {
  const entrypoint = path ?? process.argv[1]
  if (!entrypoint) {
    throw new Error(
      'durabl version gate: no path given and process.argv[1] is empty — ' +
        'pass a path explicitly.',
    )
  }
  const stat = await fs.stat(entrypoint)
  return stat.mtime.getTime()
}

/** Bounds the claim loop. Each retry needs another process to write between. */
const MAX_CLAIM_ATTEMPTS = 10

type GateClaim =
  /** Our write moved the row forward. `replaced` is the row it replaced. */
  | { status: 'claimed'; replaced: VersionGateDoc | null }
  /** The row already carries our version, from this run or another process. */
  | { status: 'already-ours' }
  | { status: 'behind'; newer: VersionGateDoc }

/**
 * Move the singleton row forward to `version`, never backward.
 *
 * The guarded update is the compare-and-swap. It matches nothing when the row
 * is absent *or* already at/ahead of us, so the row is read to tell those
 * apart. A losing insert, or a row that was put back in between, tries again.
 *
 * Joining a row that another run claimed clears its `claimId`, so that run can
 * no longer put the old record back over our work.
 */
async function claimVersion(
  collection: Collection<VersionGateDoc>,
  gateId: string,
  version: number,
  revision: string | undefined,
  claimId: string,
): Promise<GateClaim> {
  for (let attempt = 0; attempt < MAX_CLAIM_ATTEMPTS; attempt++) {
    const fields = {
      version,
      claimId,
      updatedAt: new Date(),
      ...(revision === undefined ? {} : { revision }),
    }
    const replaced = await collection.findOneAndUpdate(
      { _id: gateId, version: { $lt: version } },
      { $set: fields },
      { returnDocument: 'before' },
    )
    if (replaced) return { status: 'claimed', replaced }

    const current = await collection.findOne(
      { _id: gateId },
      { readPreference: 'primary' },
    )
    if (!current) {
      try {
        await collection.insertOne({ _id: gateId, ...fields })
        return { status: 'claimed', replaced: null }
      } catch (err) {
        if (!isDuplicateKeyError(err)) throw err
        continue
      }
    }
    if (typeof current.version !== 'number') {
      throw new Error(
        `durabl version gate: gate "${gateId}" holds a version that is not a number: ${String(current.version)}`,
      )
    }
    if (current.version > version) return { status: 'behind', newer: current }
    if (current.version < version) continue
    if (current.claimId === undefined || current.claimId === claimId) {
      return { status: 'already-ours' }
    }
    const joined = await collection.updateOne(
      { _id: gateId, version },
      { $unset: { claimId: '' } },
    )
    // No match means the claiming run failed first and put the old row back.
    if (joined.matchedCount === 1) return { status: 'already-ours' }
  }
  throw new Error(
    `durabl version gate: gate "${gateId}" kept changing; could not claim version ${version}`,
  )
}

/**
 * Undo our claim after a failed hook. Matches nothing if a newer version
 * replaced it or another process at our version joined it.
 */
async function restoreRecord(
  collection: Collection<VersionGateDoc>,
  gateId: string,
  version: number,
  claimId: string,
  replaced: VersionGateDoc | null,
): Promise<void> {
  const ours = { _id: gateId, version, claimId }
  if (replaced) await collection.replaceOne(ours, replaced)
  else await collection.deleteOne(ours)
}

/**
 * Build a {@link VersionGate} over `options.db`.
 *
 * The returned value is callable (register a hook) and carries `run()`.
 */
export function createVersionGate(options: VersionGateOptions): VersionGate {
  const version = normalizeVersion('version', options.version)
  const collection = options.db.collection<VersionGateDoc>(
    options.collectionName ?? 'versionGates',
  )
  const gateId = options.gateId ?? 'default'
  const logger = (options.logger ?? defaultLogger).child({
    category: 'VersionGate',
  })
  // A Set, so a module registering the same hook reference twice runs it once.
  const hooks = new Set<() => Promise<void>>()

  const gate = (hook: () => Promise<void>): void => {
    hooks.add(hook)
  }

  gate.run = async (): Promise<VersionGateResult> => {
    const claimId = randomUUID()
    const claim = (): Promise<GateClaim> =>
      claimVersion(collection, gateId, version, options.revision, claimId)

    // Claim before the first hook. Recording afterwards let an older process
    // boot during the hooks, pass the check and re-apply its work last.
    const first = await claim()
    if (first.status === 'behind') return skip(first.newer, first.newer.version, 0)

    const previousVersion =
      first.status === 'claimed' ? (first.replaced?.version ?? null) : version
    let lastClaim = first.status === 'claimed' ? first : null
    let hooksRun = 0
    try {
      for (const hook of hooks) {
        if (hooksRun > 0) {
          // Claim again rather than only read: a process at this same version
          // may have failed and put an older record back.
          const next = await claim()
          if (next.status === 'behind') {
            return skip(next.newer, previousVersion, hooksRun)
          }
          if (next.status === 'claimed') lastClaim = next
        }
        await hook()
        hooksRun += 1
      }
    } catch (err) {
      if (lastClaim) {
        try {
          await restoreRecord(
            collection,
            gateId,
            version,
            claimId,
            lastClaim.replaced,
          )
        } catch (restoreErr) {
          // The hook error is the one the caller must see.
          logger.warn(
            { err: restoreErr, version },
            'Could not put back the previous version after a failed hook',
          )
        }
      }
      throw err
    }

    const final = await claim()
    if (final.status === 'behind') {
      logger.warn(
        { version, newerVersion: final.newer.version },
        'A newer version started during the last startup hook; their work may have overlapped',
      )
    }
    logger.info({ version, previousVersion, hooksRun }, 'Ran startup hooks')
    return { ran: true, version, previousVersion, hooksRun }
  }

  function skip(
    newer: VersionGateDoc,
    previousVersion: number | null,
    hooksRun: number,
  ): VersionGateResult {
    logger.warn(
      {
        version,
        previousVersion: newer.version,
        previousRevision: newer.revision,
        hooksRun,
      },
      hooksRun === 0
        ? 'Skipping startup hooks: a newer version has already started'
        : 'Stopping startup hooks: a newer version has started',
    )
    return { ran: false, version, previousVersion, hooksRun }
  }

  return gate
}

/**
 * One-shot convenience: run `hook` only if this process carries the newest
 * version.
 *
 * Equivalent to creating a gate, registering one hook and running it. Use
 * {@link createVersionGate} when several modules need to register.
 */
export async function runIfNewestVersion(
  options: VersionGateOptions,
  hook: () => Promise<void>,
): Promise<VersionGateResult> {
  const gate = createVersionGate(options)
  gate(hook)
  return gate.run()
}
