'use strict';

// The canonical, unsharded operator/PG18 command stays unchanged. Refuse
// unrecognised command syntax instead of silently dropping a new argument.
const fs = require('node:fs');
const {spawnSync} = require('node:child_process');
const count = 8;
function partitions(scripts = require('../../package.json').scripts) {
  const [node, flag, ...files] = scripts['test:max:reliability-core'].split(/\s+/);
  if (node !== 'node' || flag !== '--test' || new Set(files).size !== files.length ||
      files.some(f => !/^(test|packages)\/[\w/-]+\.test\.js$/.test(f) || !fs.existsSync(f))) {
    throw Error('review changed reliability command before sharding');
  }
  const parts = Array.from({length:count}, () => []);
  // The mandatory complete Max lane runs the identical plain Node test.
  const covered = /^node --test packages\/max\/tests\/\*\.test\.js(?: |$)/.test(scripts['test:max']);
  const remaining = files.filter(f => !(covered && /^packages\/max\/tests\/[\w-]+\.test\.js$/.test(f)));
  if (remaining.length < count) throw Error('empty reliability partition');
  remaining.forEach((file, i) => parts[i % count].push(file));
  return parts;
}
if (require.main === module) {
  const shard = Number(process.argv[2]);
  if (!Number.isInteger(shard) || shard < 1 || shard > count) throw Error('bad shard');
  const tests = partitions()[shard - 1];
  console.log('Max reliability', shard, 'of', count, tests);
  const result = spawnSync(process.execPath, ['--test', ...tests], {stdio:'inherit'});
  if (result.error) throw result.error;
  process.exitCode = result.status ?? 1;
}
module.exports = {partitions, count};
