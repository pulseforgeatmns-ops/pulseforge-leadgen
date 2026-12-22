'use strict';
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, '../../server.js'), 'utf8');
const start = source.indexOf("if (process.env.PF_DISABLE_BACKGROUND_WORKERS === '1') {");
const stop = source.indexOf('} else {', start);
assert.ok(start >= 0 && stop > start);
const startup = new vm.Script(source.slice(start, stop + 1));

for (const [label, fixed, autonomous, expected] of [
  ['disabled by default', undefined, undefined, []],
  ['disabled explicitly', 'false', 'false', []],
  ['fixed only', 'true', 'false', ['fixed']],
  ['autonomous only', 'false', 'true', ['autonomous']],
  ['conflicting flags', 'true', 'true', []],
]) {
  test('restricted startup routes Scout scheduler ' + label, () => {
    const starts = [];
    startup.runInNewContext({
      process: { env: { PF_DISABLE_BACKGROUND_WORKERS: '1',
        SCOUT_P0_QUEUE_ENABLED: fixed, SCOUT_P0_AUTONOMOUS_ENABLED: autonomous } },
      console: { log() {} },
      startAnchorUnenrichedEnrichmentScheduler(options) {
        starts.push(options.queueOnly ? 'fixed' : options.autonomous ? 'autonomous' : 'unexpected');
      },
    });
    assert.deepEqual(starts, expected);
  });
}
