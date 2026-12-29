'use strict';
// Keep real worker deadlines independent of competing Node test files and
// simultaneous disposable database setup. Each file still uses its real
// process tree and internal concurrency. All other files retain Node defaults.
const { spawnSync } = require('node:child_process');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');

const workers = [
  'IsolatedWorkerPrototype', 'ScopedControl', 'ScopedControlPostgres',
  'SupervisedDispatch', 'SupervisedWorker',
].map(name => 'test/anchorDailyOutbound' + name + '.test.js');

function partition(files) {
  if (files.length !== new Set(files).size || files.some(f => !/^test\/[\w.-]+\.test\.js$/.test(f)))
    throw Error('Invalid, unexpanded or duplicate Anchor test selection');
  for (const file of workers) if (!files.includes(file)) throw Error('Missing worker contract ' + file);
  const rest = files.filter(f => !workers.includes(f));
  if (!rest.length) throw Error('Missing remaining Anchor contracts');
  return [workers.slice(), rest];
}

function run(files) {
  const [isolated, parallel] = partition(files);
  let failed = false;
  for (const [label, args] of [
    ['worker contracts', ['--test-concurrency=1', ...isolated]],
    ['remaining contracts', parallel],
  ]) {
    const root = mkdtempSync(join(tmpdir(), 'anchor-tests-'));
    try {
      console.log('# Anchor ' + label);
      const r = spawnSync(process.execPath, ['--test', ...args], {
        stdio: 'inherit', env: { ...process.env, TMPDIR: root, TEMP: root, TMP: root },
      });
      if (r.error) throw r.error;
      if (r.signal) throw Error('Anchor test runner interrupted by ' + r.signal);
      if (r.status !== 0) failed = true;
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  }
  if (failed) process.exitCode = 1;
}
if (require.main === module) run(process.argv.slice(2));
module.exports = { partition };
