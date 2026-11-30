'use strict';
/** Capture the C-1 legacy statement log for a tree and schema level. node c1Capture.cjs --tree <dir> --schema base|c  -> JSON */
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { startDisposablePostgres } = require('./disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./closePostgresPool');

const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const MIGS = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql', '2026-11-29-max-p0-005-package-b-durable-admission.sql'];
const C = ['2026-12-02-max-p0-005-package-c-graph-progression.sql', '2026-12-03-max-p0-005-package-c-corrections.sql'];

async function capture({ tree, schema }) {
  const repo = path.join(__dirname, '..', '..');
  const instance = await startDisposablePostgres('c1-capture-');
  const pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 2 });
  try {
    for (const f of [...MIGS, ...(schema === 'c' ? C : [])]) await pool.query(fs.readFileSync(path.join(repo, 'migrations', f), 'utf8'));
    const out = execFileSync(process.execPath, [path.join(__dirname, 'c1LegacyScenario.cjs')], {
      env: { ...process.env, TREE: tree, DATABASE_URL: instance.connectionString, MAX_AUTONOMOUS_OBJECTIVES: 'false', MAX_DURABLE_TASKS: 'false' }, maxBuffer: 64 * 1024 * 1024, encoding: 'utf8' });
    return JSON.parse(out);
  } finally { await closePostgresFixture(pool, instance); }
}
module.exports = { capture };
if (require.main === module) capture({ tree: path.resolve(arg('tree', path.join(__dirname, '..', '..'))), schema: arg('schema', 'base') })
  .then((r) => process.stdout.write(JSON.stringify(r))).catch((e) => { console.error(e); process.exit(1); });
