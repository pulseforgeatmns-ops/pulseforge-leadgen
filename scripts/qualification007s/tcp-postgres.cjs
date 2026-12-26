'use strict';
// Executor-only transport compatibility. Product and test sources are untouched.
(function () {
// fork() inherits execArgv even when its explicit environment omits this flag.
// Those isolated children need no PostgreSQL harness adapter.
if (process.env.PF_007S_TCP_ADAPTER !== '1') return;
const fs = require('node:fs');
const path = require('node:path');
const os = require('node:os');
const cp = require('node:child_process');
if (process.env.NODE_ENV !== 'test') {
  throw new Error('007S transport requires an explicit test environment');
}
const original = cp.execFileSync;
function privateDirectory(directory) {
  const real = fs.realpathSync(directory);
  const roots = [fs.realpathSync(os.tmpdir()), '/tmp'];
  const stat = fs.statSync(real);
  if (!roots.some(root => real.startsWith(root + '/')) || !stat.isDirectory()
      || stat.uid !== process.getuid() || (stat.mode & 0o077)) {
    throw new Error('007S transport refuses a non-private temporary directory');
  }
}
function record(kind) {
  if (process.env.PF_007S_TRANSPORT_LOG) fs.appendFileSync(process.env.PF_007S_TRANSPORT_LOG,
    JSON.stringify({ pid: process.pid, kind }) + '\n');
}
cp.execFileSync = function (file, args, options) {
  let next = args;
  if (path.basename(String(file)) === 'pg_ctl' && Array.isArray(args) && args.includes('start')) {
    const position = args.indexOf('-o');
    if (position >= 0) {
      const match = /^-p (\d+) -h 127\.0\.0\.1 -k (\/[^\s]+)$/.exec(args[position + 1]);
      if (match) {
        privateDirectory(match[2]);
        const directory = args[args.indexOf('-D') + 1];
        privateDirectory(directory);
        if (!fs.existsSync(path.join(directory, 'PG_VERSION'))) throw new Error('007S refuses an uninitialized cluster');
        next = [...args]; next[position + 1] = `-p ${match[1]} -h 127.0.0.1 -k ''`;
        record('private-cluster-unix-to-loopback');
      }
    }
  } else if (file === process.execPath && Array.isArray(args) && args.length === 2 && args[0] === '-e'
      && args[1].includes("SELECT current_setting('server_version') AS v, current_setting('server_version_num') AS n")) {
    const match = /host:("[^"\\]+"),port:(\d+),user:'postgres',database:'postgres'/.exec(args[1]);
    if (!match) throw new Error('007S version probe binding changed');
    privateDirectory(JSON.parse(match[1]));
    next = ['-e', args[1].replace(match[0], `host:"127.0.0.1",port:${match[2]},user:'postgres',database:'postgres'`)];
    record('running-version-probe-unix-to-loopback');
  }
  return original.call(this, file, next, options);
};
}());
