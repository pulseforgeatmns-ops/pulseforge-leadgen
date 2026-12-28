'use strict';

// Keep the launcher separate from the detached target. No server, database
// endpoint, account, key or URL is accepted from the invoking environment.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync, spawnSync } = require('node:child_process');
const { adapt } = require('./expanded.cjs');
process.umask(0o077);
const repo = path.resolve(__dirname, '../..');
const [mode, destination] = process.argv.slice(2);
assert(['baseline', 'candidate'].includes(mode) && destination,
  'node scripts/qualification007z/run.cjs baseline|candidate NEW_PRIVATE_DIRECTORY');
assert.equal(process.versions.node, '22.24.0');
assert(process.getuid() !== 0);
assert(!Object.keys(process.env).some(key =>
  /^(.*DATABASE_URL|PG(HOST|HOSTADDR|SERVICE|SERVICEFILE|DATABASE|PORT|USER|PASSWORD|PASSFILE|OPTIONS)|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)$/i.test(key)));
const git = (cwd, ...args) => execFileSync('git', args, { cwd, encoding: 'utf8' });
const rev = (cwd, ref) => git(cwd, 'rev-parse', '--verify', ref).trim();
function identity(cwd, expected) {
  assert(!fs.existsSync(path.join(cwd, '.env')));
  assert.equal(git(cwd, 'status', '--porcelain', '--untracked-files=all'), '');
  assert.equal(rev(cwd, 'HEAD'), expected);
  return { commit: expected, tree: rev(cwd, 'HEAD^{tree}') };
}
const Y = '318e25a36b976b384d4d8bb3d1a75e03ae9b166f';
const X = '7f2a6c9936819085b079abb9dc518fcefc361bd5';
const S = '9be2ad0af52a5531dde5f1a9736fb9a16d55d89b';
const launcher = identity(repo, rev(repo, 'HEAD'));
assert.equal(rev(repo, Y + '^{tree}'), 'b959976a813ef50249513287f65505b907d4a5c4');
assert.equal(rev(repo, X + '^{tree}'), 'c5d17915bf1926834ea1ea858f49428ed7b8a820');
assert.equal(rev(repo, S + '^{tree}'), '5ffa05d286355ff85afd028d2739a3c8344dea84');
git(repo, 'merge-base', '--is-ancestor', Y, launcher.commit);
git(repo, 'diff', '--exit-code', Y, launcher.commit, '--', 'package.json', 'package-lock.json',
  'scripts/qualification007y', 'scripts/database/runtime-grants.json', 'migrations');
const target = mode === 'baseline' ? Y : launcher.commit;
const deps = fs.realpathSync(path.join(repo, 'node_modules'));
const out = path.join(fs.realpathSync(path.dirname(path.resolve(destination))), path.basename(destination));
assert(out !== repo && !out.startsWith(repo + path.sep));
const pg = execFileSync('postgres', ['--version'], { encoding: 'utf8' }).trim();
assert.match(pg, / 18\.7\b/);
fs.mkdirSync(out);
const save = (file, value) => fs.writeFileSync(path.join(out, file + '.json'), JSON.stringify(value, null, 2));
const external = (commit, file) => git(repo, 'show', commit + ':scripts/' + file);
const lanes = [['race'], ['interrupted']];
if (mode === 'candidate') {
  const browser = process.env.CHROMIUM_PATH;
  assert(browser && path.isAbsolute(browser), 'set CHROMIUM_PATH');
  const version = execFileSync(browser, ['--version'], { encoding: 'utf8' }).trim();
  assert.match(version, /\b156\.0\.8078\.79\b/);
  save('browser', { version });
  lanes.push(['rebuild'], ['recovery'], ['ack']);
  for (const kind of ['missing', 'duplicate', 'contradictory']) {
    lanes.push(['history-' + kind, 'history', { PF_Z_HISTORY: kind }]);
  }
  for (const width of ['1440', '900']) {
    lanes.push(['expanded-' + width, 'browser', { CHROMIUM_PATH: browser, PF_X_WIDTH: width }]);
  }
}
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'z-'));
const app = path.join(tmp, 'app');
const s = path.join(tmp, 's');
const exits = {};
try {
  fs.mkdirSync(s);
  fs.mkdirSync(path.join(tmp, 'home'));
  git(repo, 'clone', '-qn', '--shared', repo, app);
  git(app, 'checkout', '-q', '--detach', target);
  for (const dir of [app, tmp]) fs.symlinkSync(deps, path.join(dir, 'node_modules'), 'dir');
  const before = identity(app, target);
  assert.equal(before.tree, rev(repo, target + '^{tree}'));
  save('inputs', { launcher, target: before, X, S, pg, node: process.version });
  for (const file of ['restricted-fixture.cjs', 'tcp-postgres.cjs']) {
    fs.writeFileSync(path.join(s, file), external(S, 'qualification007s/' + file));
  }
  for (const file of ['observe.cjs', 'affected-loopback.cjs']) {
    fs.writeFileSync(path.join(tmp, file), external(X, 'qualification007x/' + file));
  }
  fs.writeFileSync(path.join(tmp, 'fixture.cjs'), adapt(external(X, 'qualification007x/fixture.cjs'), target));
  const journey = path.join(tmp, 'journey.cjs');
  if (mode === 'candidate') {
    // Export the pinned declarations and full journey before registration.
    // The external profile separately runs X in full with its original fixture.
    const source = external(X, 'qualification007x/journey.test.cjs');
    const boundary = "\ntest('007X frozen W, restricted startup, two tenants and application restart'";
    assert.equal(source.split(boundary).length, 2);
    fs.writeFileSync(journey, source.slice(0, source.indexOf(boundary)) +
      '\nmodule.exports = { login, journey, change, receipts, core, stored, selection, verifyLayout };\n');
  }
  for (const [name, test = name, options = {}] of lanes) {
    const file = test + '.test.cjs';
    const evidence = path.join(out, name);
    const scratch = path.join(tmp, name);
    fs.mkdirSync(evidence);
    fs.mkdirSync(scratch);
    const env = {
      PATH: process.env.PATH, HOME: path.join(tmp, 'home'), TMPDIR: scratch, NODE_ENV: 'test',
      NODE_OPTIONS: '--require=' + path.join(tmp, 'affected-loopback.cjs'),
      PF_DISABLE_BACKGROUND_WORKERS: '1', SCOUT_P0_QUEUE_ENABLED: 'false', SCOUT_P0_AUTONOMOUS_ENABLED: 'false',
      MAX_P005_EXPECT_PG_MAJOR: '18', MAX_P005_REQUIRE_EXPECTED_PG: '1', PF_007S_TCP_ADAPTER: '1',
      PF_007S_TARGET: app, PF_007S_EVIDENCE: evidence, PF_X_S: s,
      PF_Y_FIXTURE: path.join(tmp, 'fixture.cjs'), PF_Z_EXPAND: path.join(__dirname, 'expanded.cjs'),
      PF_Z_MODE: mode, PF_Z_JOURNEY: journey, ...options,
    };
    const args = ['scripts/qualification006o/reap.py', 'node', '--require', path.join(s, 'tcp-postgres.cjs'),
      '--test', '--test-reporter=tap', '--test-concurrency=1', path.join(__dirname, file)];
    const result = spawnSync('python3', args, { env, cwd: app, encoding: 'utf8' });
    fs.writeFileSync(path.join(evidence, 'tap.log'), (result.stdout || '') + (result.stderr || ''));
    exits[name] = { exit: result.status, signal: result.signal, error: result.error?.code, args };
    save('exits', exits);
    console.log(name, 'exit', result.status);
    if (result.status !== 0 || result.error || result.signal ||
        !['tests 1', 'pass 1', 'fail 0', 'skipped 0', 'cancelled 0', 'todo 0'].every(
          line => result.stdout.split('\n').includes('# ' + line))) process.exitCode = 1;
    const residual = fs.readdirSync(scratch, { recursive: true })
      .filter(p => /(^|\/)postmaster\.pid$|\.lock$/.test(p));
    save(name + '-residual', residual);
    if (residual.length) process.exitCode = 1;
    const cleanup = path.join(evidence, 'cleanup.json');
    const stopped = fs.existsSync(cleanup) && JSON.parse(fs.readFileSync(cleanup, 'utf8'));
    if (!stopped || stopped.postmasterActive || !stopped.ownerClosed || !stopped.runtimeClosed ||
        !stopped.lockReleased || !stopped.clusterRemoved || stopped.errors.length) process.exitCode = 1;
    assert.deepEqual(identity(app, target), before);
  }
  assert.deepEqual(Object.keys(exits), lanes.map(([lane]) => lane));
  if (mode === 'candidate' && !process.exitCode) {
    const receipts = lanes.map(([lane]) => JSON.parse(fs.readFileSync(
      path.join(out, lane, 'owner-preparation.jsonl'), 'utf8').trim().split('\n').at(-1)).receiptRunId);
    assert(receipts.every(Boolean));
    assert.equal(new Set(receipts).size, receipts.length, 'must prepare independent databases');
    save('independent', { databases: receipts.length });
  }
  assert.deepEqual(identity(repo, launcher.commit), launcher);
  save('after', identity(app, target));
} finally {
  fs.rmSync(tmp, { recursive: true, force: true });
}
