'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');
const C = require('../services/paigeSchemaContract');
const { ensureOrganicSocialSchema } = require('../packages/capabilities/paigeOrganicSocial/store');
const { ensureSocialContentArtifactsTable } = require('../packages/capabilities/contentGeneration/SocialContentStore');

delete process.env.PAIGE_SCHEMA_MODE; // tests exercise the legacy DDL path explicitly
const ORGANIC = ['paige_media_assets', 'paige_content_backlog', 'paige_social_platform_history'];
const ARTIFACTS = ['paige_social_content_artifacts'];

describe('PAIGE-P0-004 schema ownership: migrations own, runtime must not diverge', () => {
  const contract = C.loadContract();
  it('the contract is derived from the canonical migrations and covers every Paige table', () => {
    for (const t of [...ORGANIC, ...ARTIFACTS]) assert.ok(Object.keys(contract.tables[t] || {}).length > 5, `${t} has columns`);
    assert.ok(contract.indexes.paige_social_content_artifacts_tenant_client_idx);
    assert.ok(contract.checks['paige_social_content_artifacts.paige_social_content_artifacts_approval_state_check']);
  });
  it('runtime organic-social DDL matches the migrations exactly (tables, columns, types, nullability, indexes)', async () => {
    const runtime = await C.captureRuntimeDdl(ensureOrganicSocialSchema);
    assert.deepEqual(C.diffSchemas(contract, runtime, { tables: ORGANIC }), []);
  });
  it('runtime social-content-artifact DDL matches the migrations exactly (incl. CHECK and index)', async () => {
    const runtime = await C.captureRuntimeDdl(ensureSocialContentArtifactsTable);
    assert.deepEqual(C.diffSchemas(contract, runtime, { tables: ARTIFACTS }), []);
  });
  it('the drift detector actually detects drift', async () => {
    const runtime = await C.captureRuntimeDdl(ensureOrganicSocialSchema);
    runtime.tables.paige_media_assets.extra_col = { type: 'text', notNull: false };
    runtime.tables.paige_content_backlog.exploration = { type: 'text', notNull: false };
    delete runtime.indexes.paige_content_backlog_client_state_idx;
    const p = C.diffSchemas(contract, runtime, { tables: ORGANIC });
    assert.ok(p.some((x) => /extra_col.*not in migrations/.test(x)) && p.some((x) => /exploration: type/.test(x)) && p.some((x) => /index paige_content_backlog_client_state_idx/.test(x)));
  });
  it('mode switch: legacy runs DDL; verify never writes and fails closed when the schema is absent', async () => {
    let ddl = 0; const writes = [];
    const db = { query: async (sql) => { const s = String(sql); if (!/^\s*SELECT/i.test(s)) writes.push(s); return { rows: [] }; } };
    assert.equal((await C.ensureOrVerify(db, ARTIFACTS, async () => { ddl++; }, {})).mode, 'legacy'); assert.equal(ddl, 1);
    await assert.rejects(C.ensureOrVerify(db, ARTIFACTS, async () => { ddl++; }, { PAIGE_SCHEMA_MODE: 'verify' }), { code: 'paige_schema_not_migrated' });
    assert.equal(ddl, 1); assert.deepEqual(writes, []);
  });
});
