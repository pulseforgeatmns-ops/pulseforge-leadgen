'use strict';
const assert = require('node:assert/strict');

// Compare the existing catalog only. All additions belong to the protected namespace.
module.exports = (before, after, delegated, mutable = []) => {
  assert.deepEqual(after.db, before.db);
  for (const [name, rows] of Object.entries(before.data)) {
    if (!mutable.includes(name)) assert.deepEqual(after.data[name], rows, name);
  }
  for (const [list, key] of [
    ['fields', 'table_name'],
    ['keys', 'rel'],
    ['triggers', 'rel'],
  ]) {
    assert.deepEqual(
      after[list].filter((x) => !x[key].startsWith('living_workspace_')),
      before[list],
    );
  }
  const originals = new Map(before.tables.map((t) => [t.relname, t]));
  const changed = [];
  for (const t of after.tables) {
    if (t.relname.startsWith('living_workspace_')) continue;
    const old = originals.get(t.relname);
    assert(old && t.owner === old.owner && t.relkind === old.relkind, t.relname);
    if (old.acl !== t.acl) changed.push(t.relname);
    originals.delete(t.relname);
  }
  assert.equal(originals.size, 0);
  const reads = ['acquisition_missions', 'clients', 'companies', 'prospects', 'session', 'users'];
  assert.deepEqual(changed.sort(), delegated ? reads : []);
  // No existing column rights may disappear or change. Only the documented
  // owner and gateway delegation may add rights to pre-existing relations.
  const expected = new Set(before.grants.map((g) => JSON.stringify(g)));
  for (const g of after.grants) {
    if (g.table_name.startsWith('living_workspace_')) {
      assert.notEqual(g.grantee, 'pulseforge_runtime');
      continue;
    }
    if (expected.delete(JSON.stringify(g))) continue;
    const { table_name: t, privilege_type: p, grantee: r } = g;
    assert(
      delegated &&
        ((r === 'lw_migration_owner' &&
          ((p === 'SELECT' && reads.includes(t)) ||
            (p === 'UPDATE' && ['companies', 'prospects', 'session'].includes(t)))) ||
          (r === 'lw_gateway_runtime' &&
            p === 'SELECT' &&
            ['acquisition_missions', 'clients', 'users'].includes(t))),
      JSON.stringify(g),
    );
  }
  assert.equal(expected.size, 0);
};
