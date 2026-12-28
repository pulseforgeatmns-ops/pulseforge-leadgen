'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');

const root = path.join(__dirname, '..');
const migration = name => fs.readFileSync(path.join(root, 'migrations', name), 'utf8');

test('005I historical chain reports its operator and base-schema blockers without replaying past them',
  { timeout: 20000 }, async t => {
    const names = fs.readdirSync(path.join(root, 'migrations'))
      .filter(name => name.endsWith('.sql') && !name.includes('.rollback.')).sort();
    assert.equal(names.length, 198);
    assert.equal(names[0], '2026-06-22-closer-status-fix.sql');
    assert.match(migration(names[0]), /\\prompt 'Type COMMIT/);
    assert.match(migration('2026-11-24-levi-scout-cycle-claim-unique.sql'),
      /CREATE UNIQUE INDEX CONCURRENTLY/);
    const sourceCatalog = JSON.parse(fs.readFileSync(path.join(root,
      'docs/migration/railway-source-catalog-20261117.json'), 'utf8'));
    assert.match(sourceCatalog._warning, /METADATA ONLY/);
    assert.ok(sourceCatalog.objects.some(row => row.schema_name === 'public'
      && row.table_name === 'pending_comments'));
    assert.ok(names.every(name =>
      !/CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+(?:public\.)?"?pending_comments\b/i
        .test(migration(name))),
    'no forward migration supplies the historical pending_comments base table');
    const pg = await startDisposablePostgres('005i-historical-');
    const owner = new Pool({ connectionString: pg.connectionString });
    owner.on('error', () => {});
    t.after(async () => { await owner.end(); await pg.stop(); });
    await owner.query(fs.readFileSync(path.join(root,
      'test/fixtures/revenueBaseSchema.sql'), 'utf8'));
    const replayed = ['2026-06-22-scout-skip-log.sql',
      '2026-06-23-agent-observability.sql'];
    for (const name of replayed) await owner.query(migration(name));
    assert.equal((await owner.query(`SELECT to_regclass('public.pending_comments') AS name`)).rows[0].name,
      null);
    await assert.rejects(owner.query(migration('2026-06-23-linkedin-slot-test.sql')),
      { code: '42P01' });
    assert.equal((await owner.query(`SELECT to_regclass('public.scout_skip_log') AS name`)).rows[0].name,
      'scout_skip_log');
  });
