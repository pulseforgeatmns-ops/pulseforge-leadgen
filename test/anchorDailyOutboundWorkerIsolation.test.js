'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { readdirSync } = require('node:fs');
const { partition } = require('../scripts/ci/anchorWorkerIsolation');
test('Anchor test partition preserves the complete shell selection exactly once', () => {
  const command = require('../package.json').scripts['test:anchor-outbound'];
  const globs = command.split('node scripts/ci/anchorWorkerIsolation.js ')[1].split(' ');
  const files = readdirSync(__dirname).map(name => 'test/' + name);
  const selected = globs.flatMap(glob => {
    const regex = new RegExp('^' + glob.replaceAll('.', '\\.').replaceAll('*', '[^/]*') + '$');
    const matches = files.filter(file => regex.test(file));
    assert.ok(matches.length, glob);
    return matches;
  });
  const [serial, parallel] = partition(selected);
  assert.equal(serial.length, 5);
  assert.ok(serial.includes('test/anchorDailyOutboundScopedControlPostgres.test.js'));
  assert.ok(serial.includes('test/anchorDailyOutboundSupervisedWorker.test.js'));
  assert.deepEqual([...serial, ...parallel].sort(), selected.slice().sort());
  assert.throws(() => partition([...selected, selected[0]]), /duplicate/);
  assert.throws(() => partition(selected.filter(f => f !== serial[0])), /Missing worker/);
  assert.throws(() => partition([...selected, 'test/missing*.test.js']), /unexpanded/);
  assert.throws(() => partition(serial), /remaining/);
});
