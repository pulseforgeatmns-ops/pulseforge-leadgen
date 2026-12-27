'use strict';
// Distinguish a known invariant failure from a setup, HTTP or cleanup failure.
// This checker never changes a raw TAP result.
const fs = require('node:fs');
const assert = require('node:assert/strict');
const path = require('node:path');
const root = process.argv[2];
const read = file => fs.readFileSync(path.join(root, file), 'utf8');
const data = file => JSON.parse(read(file + '.json'));
const before = data('inputs').target;
assert.deepEqual(before, { commit: '318e25a36b976b384d4d8bb3d1a75e03ae9b166f',
  tree: 'b959976a813ef50249513287f65505b907d4a5c4' });
assert.deepEqual(data('after'), before);
for (const [name, message] of [
  ['race', 'Z-01 expected exactly one committed initial event'],
  ['interrupted', 'Z-02 expected atomic rollback on event refusal'],
]) {
  const exit = data('exits')[name];
  assert.equal(exit.exit, 1);
  assert.equal(exit.signal, null);
  const log = read(name + '/tap.log');
  assert(log.includes(message), 'unexpected failure in ' + name);
  for (const line of ['tests 1', 'pass 0', 'fail 1', 'cancelled 0', 'skipped 0', 'todo 0']) {
    assert(log.split('\n').includes('# ' + line), line);
  }
  assert.deepEqual(data(name + '-residual'), []);
  const cleanup = data(name + '/cleanup');
  assert.deepEqual(cleanup.stops, Array(name === 'race' ? 1 : 2).fill({ exit: null, signal: 'SIGTERM' }));
  assert(cleanup.ownerClosed && cleanup.runtimeClosed && cleanup.clusterRemoved && cleanup.lockReleased);
  assert(!cleanup.postmasterActive);
  assert.deepEqual(cleanup.errors, []);
}
assert.equal(data('race/contention').writers, 2);
assert.deepEqual(data('race/reproduced'), { defect: 'Z-01', duplicateInitialEvents: 2 });
assert.deepEqual(data('interrupted/reproduced'), { defect: 'Z-02', sqlstate: '23514', reusedAfterRestart: true });
console.log('Frozen Y reproduced both failures. Both raw exits are 1. No correction qualified.');
