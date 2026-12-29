'use strict';

// The canonical unsharded operator and PG18 commands stay unchanged. Refuse
// unrecognised command syntax instead of silently dropping a new argument.
const fs = require('node:fs');
const {spawnSync} = require('node:child_process');
const count = 8;
const crash = 'test/maxP005PackageCR1CrashPostgres.test.js';
function partitions(scripts = require('../../package.json').scripts) {
  const [node, flag, ...files] = scripts['test:max:reliability-core'].split(/\s+/);
  if (node !== 'node' || flag !== '--test' || new Set(files).size !== files.length ||
      !files.includes(crash) || files.some(f => !/^(test|packages)\/[\w/-]+\.test\.js$/.test(f) || !fs.existsSync(f))) {
    throw Error('review changed reliability command before sharding');
  }
  const parts = Array.from({length:count}, () => []);
  // The mandatory complete Max lane runs the identical plain Node test.
  const covered = /^node --test packages\/max\/tests\/\*\.test\.js(?: |$)/.test(scripts['test:max']);
  const remaining = files.filter(f => f !== crash && !(covered && /^packages\/max\/tests\/[\w-]+\.test\.js$/.test(f)));
  // Leave the two long, wall-clock deadline cases alone on their runners.
  if (remaining.length < count - 2) throw Error('empty reliability partition');
  remaining.forEach((file, i) => parts[2 + i % (count - 2)].push(file));
  return parts;
}

// Each case owns a new graph. Keep the entire statement-boundary loop, its
// assertions and both independent failure modes intact. The last job receives
// the complement, including fence checks and any new cases.
const pair = (...names) => names.flatMap(n => ['sigkill','terminate'].map(mode => n+' '+mode));
const groups = [
  ['verdict-post-source-deadline sigkill'],
  ['verdict-post-source-deadline terminate'],
  pair('verdict-verifier','recover-deadline'),
  pair('refresh','cancel-root'),
  pair('verdict-fault','correction'),
  pair('verdict-attempts-exhausted','verdict-verified'),
  pair('verdict-contradicted-terminal','verdict-pending'),
];
function crashFilter(index) {
  if (!Number.isInteger(index) || index < 0 || index >= count) throw Error('bad shard');
  // Node also tests an ancestor name. A negated --test-name-pattern can
  // match that ancestor and include every case, even when the leaf fails.
  return index === count - 1
    ? '--test-skip-pattern=^K-(?:'+groups.flat().join('|')+'):'
    : '--test-name-pattern=^K-(?:'+groups[index].join('|')+'):';
}
function checkSummaries(index, text) {
  const actual = Array.from(text.matchAll(/^# R1K_SUMMARY (.+)$/gm), m => {
    const {scenario, mode} = JSON.parse(m[1]);
    return scenario+' '+mode;
  });
  const expected = groups[index] || pair('verdict-deadline');
  if (actual.length !== expected.length || expected.some(n => actual.filter(a => a === n).length !== 1) ||
      (index === count - 1 && !/^ok \d+ - K-fence /m.test(text))) {
    throw Error('missing or duplicate crash case in shard '+(index+1));
  }
}

if (require.main === module) {
  const index = Number(process.argv[2])-1;
  const filter = crashFilter(index);
  const tests = partitions()[index];
  console.log('Max reliability', index+1, 'of', count, filter, tests);
  const result = spawnSync(process.execPath,
    ['--test','--test-reporter=tap',filter,crash],
    {encoding:'utf8',maxBuffer:16*1024*1024,stdio:['ignore','pipe','inherit']});
  if (result.stdout) process.stdout.write(result.stdout);
  if (result.error) throw result.error;
  if (result.status !== 0) throw Error('crash matrix failed');
  checkSummaries(index,result.stdout);
  if (tests.length) {
    const rest = spawnSync(process.execPath, ['--test', ...tests], {stdio:'inherit'});
    if (rest.error) throw rest.error;
    process.exitCode = rest.status ?? 1;
  }
}
module.exports = {partitions, count, crash, crashFilter, checkSummaries};
