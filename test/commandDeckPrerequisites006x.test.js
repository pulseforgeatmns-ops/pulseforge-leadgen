'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Client } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const schema = require('../utils/runtimeSchema');
const { createPostgresMissionStore } = require('../packages/mission-engine/PostgresMissionStore');
const { createPostgresDiscoveryProfileStore } =
  require('../packages/capabilities/discovery/PostgresDiscoveryProfileStore');

const sql = name => fs.readFileSync(path.join(__dirname, '../migrations', name + '.sql'), 'utf8');
const tables = [
  ['discovery_profiles', createPostgresDiscoveryProfileStore],
  ['missions', createPostgresMissionStore],
  ['mission_audit_events', createPostgresMissionStore],
];

// Isolate only the mode predicate here. The restricted entrypoint and privilege
// manifest are tested separately with the real provisioned application pool.
test('006X store readiness and owner prerequisites', async t => {
  const pg = await startDisposablePostgres('deck-prerequisites-');
  const db = new Client({ connectionString: pg.connectionString });
  const prior = process.env.PF_PREPARED_RUNTIME_SCHEMA;
  t.after(async () => {
    if (prior === undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
    else process.env.PF_PREPARED_RUNTIME_SCHEMA = prior;
    try { await db.end(); } finally { await pg.stop(); }
  });
  await db.connect();
  delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
  const apply = async () => {
    for (const file of ['2026-07-27-mission-engine', '2026-07-27-discovery-profiles',
      '2026-08-16-living-command-deck-priority']) await db.query(sql(file));
  };
  await t.test('absent priority fails and interrupted preparation rolls back before retry', async () => {
    const missing = () => assert.rejects(db.query('SELECT * FROM command_deck_domain_priority'),
      { code: '42P01' });
    await missing();
    await db.query('BEGIN');
    await apply();
    await assert.rejects(db.query('SELECT 1/0'), { code: '22012' });
    await db.query('ROLLBACK');
    await missing();
    await apply();
    await db.query("INSERT INTO command_deck_domain_priority(tenant_id,domain_id) VALUES ('1','test')");
    await apply();
    assert.equal((await db.query('SELECT * FROM command_deck_domain_priority')).rowCount, 1);
    for (const column of ['priority_state', 'previous_state']) {
      await assert.rejects(db.query(`UPDATE command_deck_domain_priority SET ${column}='invalid'`),
        { code: '23514' });
    }
    await assert.rejects(db.query("INSERT INTO command_deck_domain_priority(tenant_id,domain_id) VALUES ('1','test')"),
      { code: '23505' });
    assert.equal((await db.query("SELECT FROM pg_indexes WHERE indexname='idx_command_deck_domain_priority_tenant'")).rowCount, 1);
  });
  await t.test('legacy owner still creates both stores and seeds once', async () => {
    await db.query('DROP TABLE mission_audit_events, missions, discovery_profiles');
    await createPostgresMissionStore(db).ensureSchema();
    const profiles = createPostgresDiscoveryProfileStore(db);
    assert.ok((await profiles.seedIfEmpty()).seeded > 0);
    assert.equal((await profiles.seedIfEmpty()).seeded, 0);
  });
  for (const managed of [false, true]) {
    const mode = managed ? 'managed' : 'explicit prepared';
    if (managed) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
    else process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
    await t.test(mode + ' uses read-only catalog and data queries', async st => {
      st.mock.method(schema, 'managedSchema', () => managed);
      await db.query('BEGIN READ ONLY');
      try {
        assert.ok((await createPostgresDiscoveryProfileStore(db).list()).length > 0);
        assert.deepEqual(await createPostgresMissionStore(db).list(), []);
        assert.deepEqual(await createPostgresMissionStore(db).listAudit('none'), []);
      } finally { await db.query('ROLLBACK'); }
    });
    for (const [name, store] of [...tables, ['discovery_profiles_status_idx', createPostgresDiscoveryProfileStore],
      ['mission_audit_mission_at_idx', createPostgresMissionStore]]) {
      await t.test(mode + ' refuses missing ' + name, async st => {
        st.mock.method(schema, 'managedSchema', () => managed);
        await db.query('BEGIN');
        try {
          await db.query(`DROP ${name.endsWith('_idx') ? 'INDEX' : 'TABLE'} ${name} CASCADE`);
          await assert.rejects(store(db).ensureSchema(), new RegExp('prepared_schema_missing: ' + name));
        } finally { await db.query('ROLLBACK'); }
      });
    }
  }
});

test('006X SPEC-118 observations and Emmett marker are distinct owner prerequisites', async t => {
  const pg = await startDisposablePostgres('deck-owner-');
  const db = new Client({ connectionString: pg.connectionString });
  const prior = process.env.PF_PREPARED_RUNTIME_SCHEMA;
  t.after(async () => {
    if (prior === undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
    else process.env.PF_PREPARED_RUNTIME_SCHEMA = prior;
    try { await db.end(); } finally { await pg.stop(); }
  });
  await db.connect();
  delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
  await assert.rejects(db.query('SELECT id FROM acquisition_missions'), { code: '42P01' });
  await db.query(sql('2026-08-19-acquisition-mission-orchestration'));
  await db.query(`
    INSERT INTO acquisition_missions(id,tenant_id,stage,status,objective)
      VALUES ('one','1','research','paused','fixture');
    INSERT INTO acquisition_mission_observations(id,mission_id,tenant_id,specialist,observation)
      VALUES ('obs','one','1','fixture','original');
  `);
  await assert.rejects(db.query('SELECT payload FROM acquisition_mission_observations'), { code: '42703' });
  const prepare = require('../services/acquisitionMissionPersistence').ensureAcquisitionMissionSchema;
  await db.query('BEGIN');
  await prepare(db);
  await db.query('ROLLBACK');
  await assert.rejects(db.query('SELECT payload FROM acquisition_mission_observations'), { code: '42703' });
  await prepare(db);
  assert.deepEqual((await db.query('SELECT observation,payload FROM acquisition_mission_observations')).rows,
    [{ observation: 'original', payload: {} }]);
  await assert.rejects(db.query('UPDATE acquisition_mission_observations SET payload=NULL'), { code: '23502' });

  await db.query('CREATE TABLE clients(id integer PRIMARY KEY); CREATE TABLE prospects(id uuid PRIMARY KEY)');
  const check = () => require('../utils/emmettAutosend').ensureEmmettAutosendSchema(db.query.bind(db));
  process.env.PF_PREPARED_RUNTIME_SCHEMA = '1';
  await assert.rejects(check(), /prepared_schema_missing: clients.warmup_start_date/);
  await db.query(sql('2026-07-02-emmett-autosend'));
  await check();
  for (const [statement, reason] of [
    ['DELETE FROM emmett_warmup_config WHERE business_day_start=6', /emmett_warmup_config.seeds/],
    ["UPDATE emmett_schema_migrations SET name='wrong'", /emmett_schema_migrations.autosend/],
    ['DROP TABLE emmett_schema_migrations', /emmett_schema_migrations.name/],
  ]) {
    await db.query('BEGIN');
    try {
      await db.query(statement);
      await assert.rejects(check(), reason);
    } finally { await db.query('ROLLBACK'); }
    await check();
  }
});
