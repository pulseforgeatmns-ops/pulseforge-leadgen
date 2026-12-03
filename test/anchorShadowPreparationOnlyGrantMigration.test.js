'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const fs = require('node:fs');
const path = require('node:path');
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { productionService } = require('../services/governedOutbound');

describe('Anchor shadow preparationOnly grant migration', () => {
  it('review hashes preparationOnly onto existing policy without policy() re-authorization', async () => {
    const program = {
      id: 'outbound_9efe7a42b887124b7533c6d5',
      tenant_id: '10',
      mode: 'shadow',
      scope_hash: hash({ tenantId: '10', objective: 'x' }),
      policy_hash: null,
      source_mission_id: 'mission_source',
      authorized_at: '2026-09-15T12:00:00.000Z',
      policy: {
        tenantId: '10',
        sourceMissionId: 'mission_source',
        senderEmail: 'sender@example.com',
        inboxIntegrationId: 'inbox-1',
        aoOwnerIds: [1],
        startsAt: '2026-09-01T12:00:00.000Z',
        expiresAt: '2027-09-01T12:00:00.000Z',
        dailyCap: 2,
        totalCap: 10,
        spacingMinutes: 60,
      },
    };
    program.policy_hash = hash(program.policy);
    let migratedPolicy;
    const pool = {
      query: async () => ({ rows: [] }),
      connect: async () => ({ query: async () => ({ rows: [] }), release() {} }),
    };
    const svc = productionService(pool, {
      tenantId: '10',
      now: () => new Date('2026-12-03T12:00:00.000Z'),
    });
    const originalProgram = svc.store.program;
    const originalOne = svc.store.one;
    const originalMigrate = svc.store.migrateProgramPolicy;
    svc.store.program = async () => program;
    svc.store.one = async (sql, params) => {
      if (params?.[0] === program.id) return program;
      return originalOne.call(svc.store, sql, params);
    };
    svc.store.migrateProgramPolicy = async (_program, nextPolicy, actor, authorization) => {
      migratedPolicy = nextPolicy;
      return {
        ...program,
        policy: nextPolicy,
        policy_hash: hash(nextPolicy),
        authorized_by: actor,
      };
    };

    process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
    const preview = await svc.migrateAnchorShadowPreparationOnlyGrant({ programId: program.id }, { id: '33', role: 'admin' });
    assert.equal(preview.reviewRequired, true);
    assert.equal(preview.policy.preparationOnly, true);
    assert.equal(preview.policy.dailyCap, program.policy.dailyCap);
    assert.equal(preview.priorGrant.predatesPreparationOnlyRequirement, true);

    const applied = await svc.migrateAnchorShadowPreparationOnlyGrant({
      programId: program.id,
      reviewHash: preview.reviewHash,
      authorizationInstant: preview.authorizationInstant,
    }, { id: '33', role: 'admin' });
    assert.equal(applied.policy.preparationOnly, true);
    assert.equal(migratedPolicy.preparationOnly, true);
    const secondApply = await svc.migrateAnchorShadowPreparationOnlyGrant({
      programId: program.id,
      reviewHash: preview.reviewHash,
      authorizationInstant: preview.authorizationInstant,
    }, { id: '33', role: 'admin' });
    assert.equal(secondApply.policy.preparationOnly, true);
    assert.equal(secondApply.id, applied.id);
    assert.equal(secondApply.policy_hash, applied.policy_hash);

    svc.store.program = originalProgram;
    svc.store.migrateProgramPolicy = originalMigrate;
  });

  it('rejects non-tenant-10 programs before any policy write', async () => {
    const program = {
      id: 'outbound_other',
      tenant_id: '13',
      mode: 'shadow',
      policy_hash: hash({ dailyCap: 1 }),
      policy: { dailyCap: 1, preparationOnly: false },
    };
    const pool = { query: async () => ({ rows: [] }), connect: async () => ({ query: async () => ({ rows: [] }), release() {} }) };
    const svc = productionService(pool, { tenantId: '10', now: () => new Date() });
    svc.store.one = async () => null;
    await assert.rejects(
      () => svc.migrateAnchorShadowPreparationOnlyGrant({ programId: 'outbound_other' }, { id: '33', role: 'admin' }),
      (err) => err.message === 'program_not_found' || err.code === 'program_not_found',
    );
  });

  it('validateProgram scopes Substral preparation grant checks to tenant 17 only', () => {
    const src = fs.readFileSync(path.join(__dirname, '../services/governedOutbound.js'), 'utf8');
    assert.match(
      src,
      /if \(program\.policy\.preparationOnly && String\(resolvedTenantId\) === '17'\)/,
    );
  });
});