'use strict';
const assert = require('node:assert/strict');
const domains = ['acquisition', 'campaigns', 'clients', 'content'];

function initialPriorities(rows, tenants, expectations) {
  assert.deepEqual(rows.map(row => [row.tenant_id, row.domain_id]).sort(),
    tenants.flatMap(tenant => domains.map(domain => [tenant, domain])).sort());
  for (const row of rows) {
    const expected = expectations[row.tenant_id]?.[row.domain_id];
    assert.ok(expected, 'Missing independent calculation for priority row');
    assert.deepEqual([row.priority_state, row.transition_reason, row.evidence_refs],
      [expected.state, expected.reason, expected.evidence]);
    assert.equal(row.previous_state, null, 'First load fabricated history');
    assert.equal(row.reviewed_at, null);
    assert.deepEqual(row.changed_at, row.updated_at);
    assert.ok(Number.isFinite(Date.parse(row.changed_at)));
  }
}

function unchanged(actual, expected) {
  assert.deepEqual(actual, expected, 'Persisted fields changed during unchanged load');
}

const columns = {
  id: 'id', version: 'version', name: 'name', description: 'description',
  tenant_id: 'tenantId', client_ids: 'clientIds', industry_targets: 'industryTargets',
  geography: 'geography', target_count: 'targetCount', required_signals: 'requiredSignals',
  preferred_signals: 'preferredSignals', excluded_signals: 'excludedSignals',
  ranking_weights: 'rankingWeights', minimum_confidence: 'minimumConfidence',
  deduplication_rules: 'deduplicationRules', review_policy: 'reviewPolicy', status: 'status',
  parent_id: 'parentId', created_at: 'createdAt', updated_at: 'updatedAt',
};

function seeds(rows, definitions, start, finish) {
  assert.equal(rows.length, definitions.length);
  for (const seed of definitions) {
    const [row, ...duplicates] = rows.filter(item => item.id === seed.id && item.version === seed.version);
    assert.ok(row && !duplicates.length);
    assert.deepEqual(Object.keys(row).sort(), Object.keys(columns).sort());
    for (const [column, field] of Object.entries(columns)) {
      if (column === 'created_at' || column === 'updated_at') {
        const date = new Date(row[column]).getTime();
        assert.ok(date >= start && date <= finish, 'Seed time outside initialization');
      } else assert.deepEqual(row[column], seed[field], 'Seed field ' + column);
    }
  }
}

function changes(before, after, writes, expected, expectedWrites = expected) {
  assert.deepEqual(Object.keys(before.tables), Object.keys(after.tables));
  const changed = Object.keys(before.tables).filter(table =>
    before.tables[table].digest !== after.tables[table].digest
    || before.tables[table].n !== after.tables[table].n);
  assert.deepEqual(changed.sort(), [...expected].sort(), 'Unexpected fingerprint change');
  assert.deepEqual(before.sequences, after.sequences, 'Sequence state changed');
  const successful = writes.filter(entry => entry.outcome === 'ok' && entry.relation &&
    entry.rows !== 0 && !['BEGIN','COMMIT','ROLLBACK'].includes(entry.verb));
  for (const write of successful) {
    assert(expectedWrites.includes(write.relation), 'Unexpected SQL write ' + write.relation);
    assert(write.pid && write.connection && write.stage && write.stack.length, 'Incomplete write trace');
  }
  for (const table of expectedWrites) assert(successful.some(entry => entry.relation === table),
    'Missing successful SQL trace for ' + table);
}

module.exports = { initialPriorities, unchanged, seeds, changes, domains };
