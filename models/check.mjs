import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import process from 'node:process'

const cwd = import.meta.dirname
const files = readdirSync(cwd)
const modules = files.filter(file => file.endsWith('.tla')).map(file => file.slice(0, -4))

function run(args, expectedCode = 0) {
  const command = spawnSync('everystate', args, { cwd, encoding: 'utf8' })
  if (command.error) throw command.error
  assert.equal(command.status, expectedCode, command.stdout + command.stderr)
  return command.stdout
}

for (const model of modules) {
  const spec = model + '.tla'
  const verdict = JSON.parse(run(['-json', spec]))
  assert.equal(verdict.status, 'ok')
  assert.equal(verdict.queue, 0)
  process.stdout.write(model + ': ' + verdict.distinct + ' distinct states checked\n')

  const adapter = model + '.trace.mjs'
  if (readFileSync(join(cwd, model + '.cfg'), 'utf8').includes('\\* trace: required')) {
    assert.ok(files.includes(adapter), model + ' requires an implementation trace adapter')
  }
  if (files.includes(adapter)) {
    const { default: observe } = await import('./' + adapter)
    const trace = await observe()
    assert.ok(trace.length > 1, adapter + ' recorded no transitions')
    const dir = mkdtempSync(join(tmpdir(), 'durabl-trace-'))
    try {
      const path = join(dir, 'trace.json')
      writeFileSync(path, JSON.stringify(trace))
      run(['conform', '-trace', path, spec])
      process.stdout.write(model + ': ' + trace.length + ' implementation observations conform\n')
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  }
}

// An additional cfg names its module and the specific expected failure.
for (const file of files.filter(file => file.endsWith('.cfg') && !modules.includes(file.slice(0, -4)))) {
  const cfg = readFileSync(join(cwd, file), 'utf8')
  const match = /^\\\* expect: (\w+) (invariant|action-property) (\w+)$/m.exec(cfg)
  assert.ok(match, file + ' is missing its expected counterexample')
  const [, model, status, name] = match
  const verdict = JSON.parse(run(['-json', '-config', file, model + '.tla'], status === 'invariant' ? 12 : 13))
  assert.equal(verdict.status, status)
  assert.equal(verdict.name, name)
  process.stdout.write(file + ': ' + verdict.trace.slice(1).map(step => step.action).join(' -> ') + '\n')
}
