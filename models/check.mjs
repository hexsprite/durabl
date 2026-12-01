import process from 'node:process'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'

const cwd = import.meta.dirname

function check(model, config = model, expectedViolation, status = 'invariant', exitCode = 12) {
  const args = ['-json', '-config', config + '.cfg', model + '.tla']
  const run = spawnSync('everystate', args, { cwd, encoding: 'utf8' })
  if (run.error) throw run.error
  const result = JSON.parse(run.stdout)
  const detail = run.stdout + run.stderr
  assert.equal(result.status, expectedViolation ? status : 'ok', detail)
  assert.equal(run.status, expectedViolation ? exitCode : 0, detail)
  if (expectedViolation) {
    assert.equal(result.name, expectedViolation, detail)
    const actions = result.trace.slice(1).map(step => step.action)
    process.stdout.write(config + ': ' + result.name + ' via ' + actions.join(' -> ') + '\n')
  } else {
    assert.equal(result.queue, 0, detail)
    process.stdout.write(model + ': ' + result.distinct + ' distinct states checked\n')
  }
}

check('Lease', 'LeaseHistorical', 'RenewedLeaseSurvives')
for (const model of ['Lease', 'Lifecycle', 'Receipts', 'Coalescing', 'Admission', 'Replay', 'Watcher']) {
  check(model)
}
check('Replay', 'ReplayCrash', 'AtMostOneInvocation')
check('Lease', 'LeaseLateCompletion', 'NoLateCompletion', 'action-property', 13)
