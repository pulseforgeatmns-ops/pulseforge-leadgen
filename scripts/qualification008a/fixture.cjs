'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const target = require('node:module').createRequire(path.resolve('package.json'));
const z = target('./scripts/qualification007z/expanded.cjs');
const read = name => fs.readFileSync(name, 'utf8');

if (require.main === module) {
  const [dir, sha] = process.argv.slice(2);
  const fixture = path.join(dir, 'fixture.cjs');
  fs.writeFileSync(fixture, z.adapt(read(fixture), sha));
  const boundary = "\ntest('007X frozen W, restricted startup, two tenants and application restart'";
  const source = read(path.join(dir, 'journey.test.cjs')).split(boundary);
  assert.equal(source.length, 2);
  fs.writeFileSync(path.join(dir, 'helpers.cjs'), source[0] + '\nmodule.exports = { login, change, core, ask, detect, ready };');
}

function expand(code) {
  // The test owner installs the optional tables before the unchanged manifest
  // is applied. No preparation step, runtime policy or grant is replaced.
  const marker = '  const installer = await db.connect();';
  return z.replaceOne(z.expand(code), marker,
    '  await require(process.env.PF_Z_EXPAND).optional(db);\n' + marker);
}
function table(file, name) {
  const sql = read('migrations/' + file).split('CREATE TABLE IF NOT EXISTS ' + name + ' (');
  assert.equal(sql.length, 2);
  assert(sql[1].includes('\n);'));
  return 'CREATE TABLE IF NOT EXISTS ' + name + ' (' + sql[1].split('\n);')[0] + '\n);';
}
const campaigns = () => table('2026-07-18-anchor-phone-setter-immediate-cash-v1.sql', 'campaigns');
async function optional(db) {
  const { rows: [identity] } = await db.query('SELECT current_user AS role, current_database() AS db, host(inet_server_addr()) AS addr');
  assert.deepEqual(identity, { role: 'fixture_owner', db: 'runtime_fixture', addr: '127.0.0.1' });
  // Import the isolated relation declarations only. Do not run the Anchor
  // targeting script, create any live artifact or reconstruct historical DDL.
  await db.query(campaigns());
  await db.query(table('2026-08-16-specialist-direction.sql', 'content_recommendations'));
  await db.query(table('2026-12-09-sketch-artifact-foundation.sql', 'sketch_sites'));
  const social = read('test/paigeSocialPostgres.test.js').match(/CREATE TABLE pending_comments\(([^)]+gen_random_uuid\(\)[^)]+)\)/);
  assert(social);
  for (const field of ['status TEXT', 'channel TEXT']) {
    assert(social[1].split(', ').includes(field));
    await db.query('ALTER TABLE pending_comments ADD COLUMN IF NOT EXISTS ' + field);
  }
  const { rows: [sources] } = await db.query("SELECT to_regclass('content_outcomes') AS legacy, to_regclass('outcomes') AS generic");
  assert.deepEqual(sources, { legacy: null, generic: null });
}
module.exports = { ...z, expand, optional, campaigns };
