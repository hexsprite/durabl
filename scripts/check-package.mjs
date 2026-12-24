/**
 * Check the package as a consumer gets it: `npm pack`, install the tarball in
 * an empty folder, then load it, type-check it and run the quickstart there.
 *
 * Typecheck, lint and tests all read `src/`, so none of them can see a broken
 * exports map or a broken `dist/`. Run `npm run build` first, or use
 * `npm run check:package`, which does both.
 */
import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'

import { MongoClient } from 'mongodb'
import { MongoMemoryReplSet } from 'mongodb-memory-server'

const root = fileURLToPath(new URL('..', import.meta.url))
const exec = promisify(execFile)

/** Run a command; on failure, throw with everything it printed. */
async function run(command, args, options = {}) {
  try {
    const { stdout } = await exec(command, args, { timeout: 180_000, ...options })
    return stdout
  } catch (err) {
    throw new Error(
      `${command} ${args.join(' ')} failed (exit ${err.code})\n${err.stdout}${err.stderr}`,
      { cause: err },
    )
  }
}

const failures = []
async function check(name, fn) {
  try {
    await fn()
    console.log(`ok    ${name}`)
  } catch (err) {
    failures.push(name)
    console.log(`FAIL  ${name}\n${err.message.replace(/^/gm, '      ')}`)
  }
}

function assert(condition, message) {
  if (!condition) throw new Error(message)
}

/** The version this repo has installed, so the consumer tests against it. */
async function installed(name) {
  const manifest = join(root, 'node_modules', name, 'package.json')
  return `${name}@${JSON.parse(await readFile(manifest, 'utf8')).version}`
}

const ENTRIES = ['.', './eslint', './testing']

/**
 * Shared by the ESM and CommonJS load scripts. The errors below are thrown by
 * code inside `durabl/testing` and matched against the classes `durabl`
 * exports, so two copies of a class fail here.
 */
const LOAD_BODY = `
  assert.equal(typeof durabl.JobQueue, 'function')
  assert.equal(typeof testing.testOrchestration, 'function')
  assert.ok(eslintPlugin.rules['no-nondeterministic-control-path'])

  // A bundler can rename classes, which spoils stack traces and logs.
  const classes = [durabl, testing].flatMap((entry) =>
    Object.entries(entry).filter(
      ([, value]) => typeof value === 'function' && /^class\\b/.test(String(value)),
    ),
  )
  for (const known of ['JobQueue', 'MongoJobQueue', 'StepTimeout', 'TestOrchestration']) {
    assert.ok(
      classes.some(([exported]) => exported === known),
      known + ' is not among the exported classes, so its name goes unchecked',
    )
  }
  assert.deepEqual(
    classes.filter(([exported, value]) => value.name !== exported)
      .map(([exported, value]) => exported + ' is named ' + value.name),
    [],
  )

  const thrown = async (attempt) => {
    try {
      await attempt()
    } catch (err) {
      return err
    }
    assert.fail('expected the orchestration to throw')
  }
  const check = async (name, attempt) => {
    const err = await thrown(attempt)
    assert.ok(
      err instanceof durabl[name],
      'durabl/testing threw ' + err.name + ', which is not instanceof durabl.' + name,
    )
  }

  class NotStorable {}
  await check('NonSerializableStepResult', () =>
    testing
      .testOrchestration(async (job, octx) => {
        await octx.step('bad', async () => new NotStorable())
      })
      .run(),
  )
  await check('StepTimeout', () =>
    testing
      .testOrchestration(
        async (job, octx) => {
          await octx.step('slow', () => new Promise(() => {}))
        },
        { stepTimeoutMs: 5 },
      )
      .run(),
  )
  await check('NondeterminismError', async () => {
    const t = testing.testOrchestration(async (job, octx) => {
      await octx.step('before', async () => 1)
    })
    await t.run()
    await t.resumeWith(async (job, octx) => {
      await octx.step('renamed', async () => 1)
    })
  })
`

const LOAD_ESM = `
import assert from 'node:assert/strict'
import * as durabl from 'durabl'
import eslintPlugin from 'durabl/eslint'
import * as testing from 'durabl/testing'
${LOAD_BODY}`

const LOAD_CJS = `
const assert = require('node:assert/strict')
const durabl = require('durabl')
const eslintPlugin = require('durabl/eslint').default
const testing = require('durabl/testing')
;(async () => {${LOAD_BODY}})().catch((err) => {
  console.error(err)
  process.exitCode = 1
})
`

const TYPES_ESM = `
import { JobQueue, StepTimeout } from 'durabl'
import eslintPlugin, { noNondeterministicControlPath } from 'durabl/eslint'
import { testOrchestration } from 'durabl/testing'

export const used = [
  JobQueue,
  StepTimeout,
  eslintPlugin.rules,
  noNondeterministicControlPath,
  testOrchestration,
]
`

const TYPES_CJS = `
import durabl = require('durabl')
import eslint = require('durabl/eslint')
import testing = require('durabl/testing')

export const used = [
  durabl.JobQueue,
  durabl.StepTimeout,
  eslint.default.rules,
  eslint.noNondeterministicControlPath,
  testing.testOrchestration,
]
`

const RESOLUTIONS = {
  nodenext: { module: 'nodenext', moduleResolution: 'nodenext' },
  bundler: { module: 'preserve', moduleResolution: 'bundler' },
}

const work = await mkdtemp(join(tmpdir(), 'durabl-pack-'))
let replset
try {
  // npm 11 prints an array, npm 12 an object keyed by package name.
  const [packed] = Object.values(
    JSON.parse(
      await run('npm', ['pack', '--json', '--pack-destination', work], { cwd: root }),
    ),
  )
  await writeFile(join(work, 'package.json'), '{ "private": true }\n')
  const peers = ['mongodb', 'eslint', '@typescript-eslint/utils', 'typescript', '@types/node']
  await run(
    'npm',
    [
      'install',
      '--no-audit',
      '--no-fund',
      join(work, packed.filename),
      ...(await Promise.all(peers.map(installed))),
    ],
    { cwd: work },
  )
  const pkgDir = join(work, 'node_modules', 'durabl')
  const manifest = JSON.parse(await readFile(join(pkgDir, 'package.json'), 'utf8'))

  await check('every exports target exists in the tarball', () => {
    const targets = (value) =>
      typeof value === 'string' ? [value] : Object.values(value).flatMap(targets)
    const all = [manifest.main, manifest.module, manifest.types, ...targets(manifest.exports)]
    const missing = all.filter((target) => !existsSync(join(pkgDir, target)))
    assert(missing.length === 0, `missing: ${missing.join(', ')}`)
  })

  await check('every entry has its own types for import and require', () => {
    for (const entry of ENTRIES) {
      const { import: esm, require: cjs } = manifest.exports[entry]
      assert(esm?.types?.endsWith('.d.mts'), `${entry}: import has no .d.mts types`)
      assert(cjs?.types?.endsWith('.d.ts'), `${entry}: require has no .d.ts types`)
    }
  })

  for (const [format, file, source] of [
    ['ESM', 'load.mjs', LOAD_ESM],
    ['CommonJS', 'load.cjs', LOAD_CJS],
  ]) {
    await writeFile(join(work, file), source)
    await check(`${format}: entries load and class names and instanceof hold`, () =>
      run(process.execPath, [file], { cwd: work }),
    )
  }

  await writeFile(join(work, 'types.mts'), TYPES_ESM)
  await writeFile(join(work, 'types.cts'), TYPES_CJS)
  const tsc = join(work, 'node_modules', 'typescript', 'bin', 'tsc')
  for (const [resolution, options] of Object.entries(RESOLUTIONS)) {
    for (const [format, file] of [
      ['ESM', 'types.mts'],
      ['CommonJS', 'types.cts'],
    ]) {
      const config = `tsconfig.${resolution}.${format}.json`
      await writeFile(
        join(work, config),
        JSON.stringify({
          compilerOptions: {
            ...options,
            target: 'es2022',
            strict: true,
            noEmit: true,
            // On, it would also skip durabl's declarations, and a broken one
            // would silently become `any`.
            skipLibCheck: false,
            types: ['node'],
          },
          files: [file],
        }),
      )
      await check(`${format}: tsc passes with ${resolution} resolution`, () =>
        run(process.execPath, [tsc, '-p', config], { cwd: work }),
      )
    }
  }

  // Always a throwaway server: the broken run below leaves failed jobs behind.
  replset = await MongoMemoryReplSet.create({
    replSet: { count: 1 },
    // The 10s default is too short on a busy machine.
    instanceOpts: [{ launchTimeout: 60_000 }],
  })
  const env = { ...process.env, MONGO_URL: replset.getUri() }
  const example = await readFile(join(root, 'examples', 'quickstart.mjs'), 'utf8')

  await check('quickstart completes both jobs', async () => {
    await writeFile(join(work, 'quickstart.mjs'), example)
    const output = await run(process.execPath, ['quickstart.mjs'], { cwd: work, env })
    const client = await MongoClient.connect(env.MONGO_URL)
    try {
      const completed = await client
        .db('durabl_example')
        .collection('example_jobs')
        .countDocuments({ status: 'completed' })
      assert(completed === 2, `${completed} of 2 jobs completed\n${output}`)
    } finally {
      await client.close()
    }
  })

  await check('quickstart exits non-zero when its jobs fail', async () => {
    const marker = 'console.log(`hello, ${job.data.name}`)'
    assert(example.includes(marker), `quickstart no longer contains ${marker}`)
    await writeFile(
      join(work, 'broken.mjs'),
      example.replace(marker, "throw new Error('broken on purpose')"),
    )
    const exitedZero = await run(process.execPath, ['broken.mjs'], { cwd: work, env }).then(
      () => true,
      () => false,
    )
    assert(!exitedZero, 'every job failed and the example still exited 0')
  })
} finally {
  await replset?.stop()
  await rm(work, { recursive: true, force: true })
}

if (failures.length > 0) {
  console.error(`\n${failures.length} package check(s) failed`)
  process.exit(1)
}
console.log('\npackage checks passed')
