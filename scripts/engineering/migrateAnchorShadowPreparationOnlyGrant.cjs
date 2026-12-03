#!/usr/bin/env node
'use strict';
/**
 * Grant preparationOnly on an existing Tenant 10 shadow program (replacement canary guard).
 * Uses migrateProgramPolicy + program_policy_migrated audit — no raw SQL on policy JSON.
 *
 *   node scripts/engineering/migrateAnchorShadowPreparationOnlyGrant.cjs --dry-run --operator=33 --program-id=outbound_9efe7a42b887124b7533c6d5
 *   node scripts/engineering/migrateAnchorShadowPreparationOnlyGrant.cjs --confirm-production --operator=33 --program-id=outbound_9efe7a42b887124b7533c6d5
 */
process.env.DOTENV_CONFIG_QUIET = 'true';
require('dotenv').config({ quiet: true });

const pool = require('../../db');
const { productionService } = require('../../services/governedOutbound');
const { hash } = require('../../packages/acquisition-mission/DailyOutboundPolicy');

const TENANT_ID = '10';

function parseArgs(argv) {
  const dryRun = argv.includes('--dry-run');
  const confirm = argv.includes('--confirm-production');
  const operatorArg = argv.find((a) => a.startsWith('--operator='));
  const programArg = argv.find((a) => a.startsWith('--program-id='));
  const reviewHashArg = argv.find((a) => a.startsWith('--review-hash='));
  const authInstantArg = argv.find((a) => a.startsWith('--authorization-instant='));
  return {
    dryRun,
    confirm,
    operatorId: operatorArg ? operatorArg.split('=')[1] : null,
    programId: programArg ? programArg.split('=')[1] : null,
    reviewHash: reviewHashArg ? reviewHashArg.split('=')[1] : null,
    authorizationInstant: authInstantArg ? authInstantArg.slice('--authorization-instant='.length) : null,
  };
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (!args.dryRun && !args.confirm) {
    console.log('Usage: node scripts/engineering/migrateAnchorShadowPreparationOnlyGrant.cjs (--dry-run|--confirm-production) --operator=ID --program-id=outbound_...');
    process.exit(2);
  }
  if (!args.operatorId) throw Object.assign(new Error('--operator required'), { code: 'operator_required' });
  if (!args.programId) throw Object.assign(new Error('--program-id required'), { code: 'program_id_required' });
  if (!process.env.DATABASE_URL) throw Object.assign(new Error('DATABASE_URL required'), { code: 'runtime_env_missing' });

  const actor = { id: args.operatorId, role: 'admin' };
  const svc = productionService(pool, { tenantId: TENANT_ID });
  const program = await svc.store.one(
    'SELECT * FROM acquisition_outbound_programs WHERE id=$1 AND tenant_id=$2',
    [args.programId, TENANT_ID],
  );
  if (!program) throw Object.assign(new Error('program_not_found'), { code: 'program_not_found' });

  const input = { programId: args.programId };
  if (args.reviewHash) {
    input.reviewHash = args.reviewHash;
    input.authorizationInstant = args.authorizationInstant;
  }

  const preview = await svc.migrateAnchorShadowPreparationOnlyGrant(input, actor);
  if (preview.reviewRequired) {
    if (args.dryRun) {
      console.log(JSON.stringify({
        dryRun: true,
        reviewRequired: true,
        ...preview,
        sendingRemainsDisabled: true,
      }, null, 2));
      await pool.end();
      return;
    }
    const applied = await svc.migrateAnchorShadowPreparationOnlyGrant({
      programId: args.programId,
      reviewHash: preview.reviewHash,
      authorizationInstant: preview.authorizationInstant,
    }, actor);
    const eventId = hash(['program_policy_migrated', [args.programId, applied.policy_hash]]);
    const eventRow = await pool.query(
      'SELECT id, payload FROM acquisition_outbound_events WHERE id=$1 AND tenant_id=$2',
      [eventId, TENANT_ID],
    );
    console.log(JSON.stringify({
      migrated: true,
      programId: applied.id,
      policyHash: applied.policy_hash,
      preparationOnly: applied.policy?.preparationOnly === true,
      migrationEventId: eventRow.rows[0]?.id ?? null,
      priorGrant: preview.priorGrant,
    }, null, 2));
  } else {
    console.log(JSON.stringify({
      migrated: false,
      alreadyGranted: preview.policy?.preparationOnly === true,
      programId: preview.id,
      policyHash: preview.policy_hash,
    }, null, 2));
  }
  await pool.end();
}

if (require.main === module) {
  main().catch((err) => {
    console.error(JSON.stringify({ error: err.code || err.message }));
    process.exit(1);
  });
}

module.exports = { main, parseArgs };