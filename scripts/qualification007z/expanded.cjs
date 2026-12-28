'use strict';

// Private adaptation of the X test fixture, never of its application checkout.
// The original S source is verified by X before this code sees the extracted recipe.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

function replaceOne(text, from, to) {
  assert.equal(text.split(from).length, 2, 'fixture boundary changed: ' + from);
  return text.replace(from, () => to);
}

function expand(code) {
  // SPEC-083 requires a UUID session PK. Omit ONLY the incompatible synthetic
  // placeholder from the in-memory seed declarations. Never drop a table.
  const stub = 'CREATE TABLE cie_interview_sessions(id text PRIMARY KEY, client_id int, status text, interview_state jsonb);';
  code = replaceOne(code, 'source.slice(0, index) +',
    'require(process.env.PF_Z_EXPAND).replaceOne(source.slice(0, index), ' +
      JSON.stringify(stub) + ', "") +');
  // The shared BASE list already installs SPEC-095 operator objectives.
  return replaceOne(code, '  await shared.seed(db);',
    '  await shared.seed(db);\n  await require(process.env.PF_Z_EXPAND).install(db);');
}

async function install(db) {
  const { rows: [identity] } = await db.query(
    'SELECT current_user AS role, current_database() AS db, host(inet_server_addr()) AS address');
  assert.deepEqual(identity, { role: 'fixture_owner', db: 'runtime_fixture', address: '127.0.0.1' });
  const files = [
    '2026-07-27-mission-engine.sql',
    '2026-08-06-client-intelligence-engine.sql',
    '2026-08-13-content-outcome-intelligence.sql',
    '2026-08-17-operator-context.sql',
  ];
  for (const name of files) {
    await db.query(fs.readFileSync(path.join(process.cwd(), 'migrations', name), 'utf8'));
  }
  for (const table of ['operator_objectives', 'missions', 'content_publications', 'content_business_outcomes',
    'cie_business_blueprints', 'operator_contexts', 'operator_context_rebuild_events']) {
    const { rows: [row] } = await db.query('SELECT to_regclass($1)::text AS name', [table]);
    assert.equal(row.name, table);
  }
  fs.writeFileSync(path.join(process.env.PF_007S_EVIDENCE, 'expanded.json'),
    JSON.stringify({ identity, files, objectives: '2026-08-13-operator-objectives.sql via BASE' }, null, 2));
}

function adapt(original, revision) {
  assert.match(revision, /^[a-f0-9]{40}$/);
  let copy = replaceOne(original, '7ed192125a6c878a4f9fd431b6c53229bf823ee0', revision);
  copy = replaceOne(copy, 'fixture._compile(code, file);',
    'fixture._compile(require(process.env.PF_Z_EXPAND).expand(code), file);');
  return replaceOne(copy, 'return { start, stop, verify,', 'return { db, runtime, start, stop, verify,');
}
module.exports = { adapt, expand, install, replaceOne };
