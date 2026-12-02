#!/usr/bin/env node
'use strict';

/**
 * Post-deploy Anchor acquisition shadow rollout (Tenant 10).
 *
 * Render shell (DATABASE_URL + secrets already in env; no manual secret entry):
 *   cd /opt/render/project/src   # or repo root on Render
 *   export RELEASE_SHA=d87254a80fc02fb8cc2fe81728e578a06766004c
 *   export SUPERSEDE_APPROVAL_REF='anchor-post-deploy-shadow-d87254a8'
 *   export SHADOW_OPERATOR_ID=''   # optional; defaults to first authorized admin/manager for tenant 10
 *   node scripts/engineering/postDeployShadowRolloutComplete.cjs --confirm-production
 *
 * Safety: refuses to authorize send. Requires ANCHOR_GOVERNED_OUTBOUND_ENABLED=false.
 * Stops after printing REPLACEMENT_CANARY_REVIEW JSON (no envelope authorization).
 */

process.env.DOTENV_CONFIG_QUIET = 'true';
require('dotenv').config({ quiet: true });

const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const TENANT_ID = '10';
const CLIENT_ID = 10;
const APP_URL = process.env.APP_URL || 'https://pulseforge-api-migration.onrender.com';
const RELEASE_SHA = (process.env.RELEASE_SHA || 'd87254a80fc02fb8cc2fe81728e578a06766004c').trim().toLowerCase();
const APPROVAL_REF = (process.env.SUPERSEDE_APPROVAL_REF || `anchor-post-deploy-shadow-${RELEASE_SHA.slice(0, 8)}`).trim();

const ROOT = path.join(__dirname, '../..');

function die(code, message, detail) {
  const out = { ok: false, code, message, ...(detail ? { detail } : {}) };
  console.error(JSON.stringify(out, null, 2));
  process.exit(typeof code === 'number' ? code : 1);
}

function parseArgv() {
  const confirm = process.argv.includes('--confirm-production');
  const skipMigrate = process.argv.includes('--skip-migrate');
  const skipPreparation = process.argv.includes('--skip-preparation');
  const skipSupersede = process.argv.includes('--skip-supersede');
  if (!confirm) {
    console.log(`Refusing without --confirm-production.

Usage:
  node scripts/engineering/postDeployShadowRolloutComplete.cjs --confirm-production

Optional:
  --skip-migrate       schema check only (no migration SQL)
  --skip-supersede     skip Josh envelope supersession
  --skip-preparation   skip Max control-loop shadow preparation refill
`);
    process.exit(2);
  }
  return { confirm, skipMigrate, skipPreparation, skipSupersede };
}

async function remoteChecks() {
  const checks = [];
  const push = (name, ok, detail) => checks.push({ name, ok: Boolean(ok), ...(detail !== undefined ? { detail } : {}) });
  try {
    const statusRes = await fetch(`${APP_URL}/api/status`, { signal: AbortSignal.timeout(15000) });
    push('http_api_status', statusRes.ok, { status: statusRes.status });
    if (statusRes.ok) {
      const body = await statusRes.json().catch(() => ({}));
      push('http_status_json', typeof body === 'object', { keys: Object.keys(body || {}) });
    }
  } catch (error) {
    push('http_api_status', false, { error: String(error.message || error).slice(0, 120) });
  }
  try {
    const loginRes = await fetch(`${APP_URL}/login`, { signal: AbortSignal.timeout(15000) });
    push('http_login_reachable', loginRes.ok, { status: loginRes.status });
  } catch (error) {
    push('http_login_reachable', false, { error: String(error.message || error).slice(0, 120) });
  }
  const { resolveDeployedRevision } = require(path.join(ROOT, 'services/maxReliability/platformRevision'));
  const rev = resolveDeployedRevision(process.env);
  push('deployed_revision', rev.ok, rev.ok ? { revision: rev.revision, sources: rev.sources } : { reason: rev.reason });
  if (rev.ok && rev.revision !== RELEASE_SHA) {
    push('revision_matches_release_sha', false, { expected: RELEASE_SHA, actual: rev.revision });
  } else {
    push('revision_matches_release_sha', rev.ok);
  }
  return { ok: checks.every((c) => c.ok), checks };
}

function assertSafetyEnv() {
  const requiredFalse = [
    ['ANCHOR_GOVERNED_OUTBOUND_ENABLED', 'false'],
  ];
  const failures = [];
  for (const [key, want] of requiredFalse) {
    const val = process.env[key];
    if (val !== want) failures.push(`${key} must be "${want}" (got ${val === undefined ? 'unset' : JSON.stringify(val)})`);
  }
  if (process.env.ALLOW_FIXTURE_FALLBACK === 'true' || process.env.allowFixtureFallback === 'true') {
    failures.push('ALLOW_FIXTURE_FALLBACK must not be enabled in production');
  }
  if (failures.length) die('safety_env_refused', failures.join('; '));
}

async function schemaPreflight(pool) {
  const names = [
    'acquisition_outbound_programs',
    'acquisition_outbound_envelopes',
    'acquisition_outbound_items',
    'acquisition_candidate_decisions',
    'api_spend_policies',
    'prospects',
    'companies',
  ];
  const rows = (await pool.query(
    `SELECT relname, to_regclass('public.' || relname) IS NOT NULL AS present
     FROM unnest($1::text[]) AS relname`,
    [names],
  )).rows;
  const missing = rows.filter((r) => !r.present).map((r) => r.relname);
  const index = (await pool.query(
    `SELECT indexname FROM pg_indexes
     WHERE schemaname='public' AND indexname='acquisition_outbound_one_active_envelope_day'`,
  )).rows;
  const { ensureEmailVerificationColumns } = require(path.join(ROOT, 'utils/emailVerificationSchema'));
  await ensureEmailVerificationColumns();
  return {
    ok: missing.length === 0,
    missingTables: missing,
    activeEnvelopeIndex: index.length === 1,
    bouncerColumnsEnsured: true,
  };
}

async function applyMigrations(pool) {
  const files = [
    '2026-12-02-anchor-acquisition-candidate-decisions.sql',
    '2026-12-02-anchor-envelope-program-day-index.sql',
  ];
  const applied = [];
  for (const file of files) {
    const full = path.join(ROOT, 'migrations', file);
    if (!fs.existsSync(full)) die('migration_missing', `Missing ${file}`);
    const sql = fs.readFileSync(full, 'utf8');
    await pool.query(sql);
    applied.push(file);
  }
  const aoExists = (await pool.query(
    "SELECT to_regclass('public.ao_communication_identities') IS NOT NULL AS present",
  )).rows[0]?.present;
  if (!aoExists) {
    const aoFile = path.join(ROOT, 'migrations/2026-10-06-ao-mailbox-001.sql');
    if (fs.existsSync(aoFile)) {
      await pool.query(fs.readFileSync(aoFile, 'utf8'));
      applied.push('2026-10-06-ao-mailbox-001.sql');
    }
  }
  return { applied };
}

async function assertSendingDisabled(pool) {
  const client = (await pool.query(
    'SELECT id, autosend_enabled, enabled_agents FROM clients WHERE id=$1',
    [CLIENT_ID],
  )).rows[0];
  if (!client) die('client_missing', 'client_id=10 not found');
  const program = (await pool.query(
    `SELECT id, mode, policy FROM acquisition_outbound_programs
     WHERE tenant_id=$1
     ORDER BY authorized_at DESC NULLS LAST LIMIT 1`,
    [TENANT_ID],
  )).rows[0];
  const prepOnly = program?.policy?.preparationOnly === true;
  const shadow = program?.mode === 'shadow' || program?.mode === 'active' && prepOnly;
  return {
    autosendEnabled: client.autosend_enabled === true,
    programId: program?.id || null,
    programMode: program?.mode || null,
    preparationOnly: prepOnly,
    shadowPreparationOk: Boolean(program) && prepOnly && client.autosend_enabled !== true,
    ok: client.autosend_enabled !== true && Boolean(program) && prepOnly,
  };
}

async function resolveEnvelopeOperator(pool) {
  const explicit = process.env.SHADOW_OPERATOR_ID && String(process.env.SHADOW_OPERATOR_ID).trim();
  if (explicit) {
    const row = (await pool.query(
      'SELECT id, role, active, client_id FROM users WHERE id=$1',
      [explicit],
    )).rows[0];
    if (!row || !row.active || Number(row.client_id) !== CLIENT_ID) {
      die('operator_invalid', `SHADOW_OPERATOR_ID ${explicit} not an active Tenant 10 admin/manager`);
    }
    return { id: Number(row.id), role: row.role, authorizedTenantId: TENANT_ID };
  }
  const row = (await pool.query(
    `SELECT id, role FROM users
     WHERE active=true AND client_id=$1 AND role IN ('admin','manager')
     ORDER BY CASE role WHEN 'admin' THEN 0 ELSE 1 END, id ASC LIMIT 1`,
    [CLIENT_ID],
  )).rows[0];
  if (!row) die('operator_missing', 'No active admin/manager with client_id=10 for envelope supersession');
  return { id: Number(row.id), role: row.role, authorizedTenantId: TENANT_ID };
}

async function resolveObjectiveOperator(pool) {
  const explicit = process.env.SHADOW_OPERATOR_ID && String(process.env.SHADOW_OPERATOR_ID).trim();
  if (explicit) {
    const authz = require(path.join(ROOT, 'services/maxReliability/objectiveAdmissionAuthorization'));
    const decision = await authz.authorizeObjectiveAdmission(pool, { id: explicit }, TENANT_ID);
    if (!decision.authorized) {
      return { skipped: true, reason: 'shadow_operator_id_not_on_objective_allowlist' };
    }
    const row = (await pool.query('SELECT id, role FROM users WHERE id=$1', [explicit])).rows[0];
    return { id: Number(row.id), role: row.role, authorizedTenantId: TENANT_ID };
  }
  const authz = require(path.join(ROOT, 'services/maxReliability/objectiveAdmissionAuthorization'));
  const candidates = (await pool.query(
    `SELECT id, role FROM users
     WHERE active=true AND client_id=$1 AND role IN ('admin','manager')
     ORDER BY CASE role WHEN 'admin' THEN 0 ELSE 1 END, id ASC`,
    [CLIENT_ID],
  )).rows;
  for (const row of candidates) {
    const decision = await authz.authorizeObjectiveAdmission(pool, { id: row.id }, TENANT_ID);
    if (decision.authorized) {
      return { id: Number(row.id), role: row.role, authorizedTenantId: TENANT_ID };
    }
  }
  return {
    skipped: true,
    reason: 'objective_allowlist_no_authorized_operator',
    note: 'Set MAX_OBJECTIVE_AUTHORITY_USER_IDS and SHADOW_OPERATOR_ID to an allowlisted user to activate durable objectives.',
  };
}

async function findSupersedeTarget(pool) {
  const explicit = process.env.SUPERSEDE_ENVELOPE_ID && String(process.env.SUPERSEDE_ENVELOPE_ID).trim();
  if (explicit) {
    const env = (await pool.query(
      `SELECT e.* FROM acquisition_outbound_envelopes e
       WHERE e.id=$1 AND e.tenant_id=$2 AND e.status='frozen' AND e.approval_id IS NULL`,
      [explicit, TENANT_ID],
    )).rows[0];
    return env || null;
  }
  const { rows } = await pool.query(
    `SELECT e.*,
       (SELECT count(*)::int FROM acquisition_outbound_items i WHERE i.envelope_id=e.id AND i.status='pending') AS pending_items
     FROM acquisition_outbound_envelopes e
     WHERE e.tenant_id=$1 AND e.status='frozen' AND e.approval_id IS NULL
     ORDER BY e.created_at DESC`,
    [TENANT_ID],
  );
  for (const env of rows) {
    if (!env.pending_items) continue;
    const items = (await pool.query(
      `SELECT i.*, p.first_name, p.email AS prospect_email, p.acquisition_metadata
       FROM acquisition_outbound_items i
       LEFT JOIN prospects p ON p.id::text = i.prospect_id OR p.id = i.prospect_id::uuid
       WHERE i.envelope_id=$1`,
      [env.id],
    )).rows;
    const joshLike = items.some((item) => {
      const snap = item.snapshot || {};
      const meta = item.acquisition_metadata || snap.message || snap.qualification || {};
      const rationale = JSON.stringify(meta).toLowerCase();
      const name = String(item.first_name || snap.greetingName || snap.message?.greetingName || '').toLowerCase();
      return name === 'josh' || rationale.includes('office interior');
    });
    if (joshLike || rows.length === 1) return env;
  }
  return rows.find((r) => r.pending_items > 0) || null;
}

async function supersedeRejectedEnvelope(pool, actor) {
  const target = await findSupersedeTarget(pool);
  if (!target) return { skipped: true, reason: 'no_frozen_envelope_to_supersede' };
  const { GovernedOutboundStore } = require(path.join(ROOT, 'services/governedOutboundStore'));
  const { supersedeFrozenEnvelope } = require(path.join(ROOT, 'services/governedEnvelopeSupersession'));
  const store = new GovernedOutboundStore(pool, TENANT_ID);
  const result = await supersedeFrozenEnvelope(store, {
    envelopeId: target.id,
    actor,
    approvalRef: APPROVAL_REF,
    reason: 'operator_supersede_rejected_josh_canary',
    preserveManifest: true,
  });
  return {
    skipped: false,
    superseded: true,
    envelopeId: target.id,
    localDay: target.local_day,
    approvalRef: APPROVAL_REF,
    itemCount: result.itemCount,
  };
}

async function runShadowPreparation(pool) {
  const savedSend = process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED;
  const savedPrep = process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED;
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
  process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = 'true';
  try {
    const { runMaxOutboundControlLoop } = require(path.join(ROOT, 'services/maxOutboundControlLoop'));
    const result = await runMaxOutboundControlLoop({
      pool,
      execute: true,
      logger: {
        log: (...args) => console.error('[max-control]', ...args),
        warn: (...args) => console.error('[max-control]', ...args),
        error: (...args) => console.error('[max-control]', ...args),
      },
    });
    return {
      halted: result.halted || null,
      preparedAdded: result.preparedAdded ?? null,
      pendingPrepared: result.pendingPrepared ?? null,
      prepareSkippedReason: result.prepareSkippedReason ?? null,
      sent: result.sent ?? 0,
      mode: result.mode ?? null,
    };
  } finally {
    if (savedSend === undefined) delete process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED;
    else process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = savedSend;
    if (savedPrep === undefined) delete process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED;
    else process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = savedPrep;
  }
}

function runResearchObjectiveCreate(operatorId) {
  const script = path.join(ROOT, 'scripts/max-reliability/researchObjective.cjs');
  const out = execFileSync(process.execPath, [
    script,
    '--create',
    '--confirm-tenant',
    '10',
    '--operator',
    String(operatorId),
  ], {
    env: process.env,
    encoding: 'utf8',
    maxBuffer: 8 * 1024 * 1024,
  });
  return JSON.parse(out);
}

async function activateConversationalObjective(pool, objectiveActor) {
  if (objectiveActor?.skipped) return objectiveActor;
  const flagsOk = process.env.MAX_AUTONOMOUS_OBJECTIVES === 'true'
    && process.env.MAX_DURABLE_TASKS === 'true';
  if (!flagsOk) {
    return {
      skipped: true,
      reason: 'conversational_durable_flags_off',
      note: 'MAX_AUTONOMOUS_OBJECTIVES and MAX_DURABLE_TASKS must already be true on Render (not set by this script).',
    };
  }
  const actor = objectiveActor;
  const { maybeAdmitObjectiveFromChat } = require(path.join(ROOT, 'services/maxConversationalObjectiveAdmission'));
  const question = [
    'Persist this as an active objective: qualify replacement Anchor facility-buyer shadow canary contacts',
    'for governed preparation review only — research and qualification, no outbound send.',
    'Admit the objective plan for durable orchestration under Tenant 10 authority bounds.',
  ].join(' ');
  const req = {
    user: { id: actor.id, role: actor.role || 'admin', client_id: CLIENT_ID },
    body: { context: { tenantId: TENANT_ID } },
    app: { locals: { pool } },
  };
  const chat = await maybeAdmitObjectiveFromChat(req, { tenantId: TENANT_ID, question });
  const research = runResearchObjectiveCreate(actor.id);
  return { conversational: chat, researchObjective: research };
}

async function buildCanaryReview(pool) {
  const envelope = (await pool.query(
    `SELECT * FROM acquisition_outbound_envelopes
     WHERE tenant_id=$1 AND status='frozen' AND approval_id IS NULL
     ORDER BY created_at DESC LIMIT 1`,
    [TENANT_ID],
  )).rows[0];
  if (!envelope) return { ok: false, reason: 'no_replacement_frozen_envelope' };

  const items = (await pool.query(
    `SELECT i.* FROM acquisition_outbound_items i
     WHERE i.envelope_id=$1 AND i.status='pending'
     ORDER BY i.id ASC`,
    [envelope.id],
  )).rows;
  const primary = items[0];
  if (!primary) return { ok: false, reason: 'frozen_envelope_has_no_pending_items', envelopeId: envelope.id };

  const prospect = (await pool.query(
    `SELECT p.id, p.first_name, p.last_name, p.email, p.job_title, p.phone,
            p.email_verified, p.email_status, p.email_verification_method,
            p.email_verified_at, p.verifier_checked_at, p.verifier_response,
            p.assigned_ao_id, p.acquisition_metadata, c.name AS company_name, c.industry
     FROM prospects p
     LEFT JOIN companies c ON c.id = p.company_id
     WHERE p.id::text = $1 OR p.id = $1::uuid
     LIMIT 1`,
    [String(primary.prospect_id || '')],
  )).rows[0];

  const { latestDecision } = require(path.join(ROOT, 'services/acquisitionCandidateDecision'));
  const { retrieveAcquisitionCandidateExplanation } = require(path.join(ROOT, 'packages/max/workspace/AcquisitionCandidateExplainability'));
  const { evaluateEmailVerificationFreshness } = require(path.join(ROOT, 'utils/emailVerificationFreshness'));

  let qualification = null;
  let maxExplain = null;
  if (primary.candidate_id) {
    const decision = await latestDecision(pool, { tenantId: TENANT_ID, candidateId: String(primary.candidate_id) });
    qualification = decision;
    try {
      maxExplain = await retrieveAcquisitionCandidateExplanation(pool, {
        tenantId: TENANT_ID,
        candidateId: String(primary.candidate_id),
      });
    } catch (error) {
      maxExplain = { error: error.code || String(error.message || error).slice(0, 160) };
    }
  }

  const bouncer = prospect
    ? evaluateEmailVerificationFreshness(prospect, { now: Date.now() })
    : { eligible: false, code: 'prospect_not_linked' };

  const snap = primary.snapshot || {};
  const senderPayload = snap.sender || snap.message?.sender || null;
  let aoIdentity = null;
  if (prospect?.assigned_ao_id) {
    aoIdentity = (await pool.query(
      `SELECT ao_id, display_name, from_email, sender_enabled, mailbox_status
       FROM ao_communication_identities WHERE ao_id=$1`,
      [prospect.assigned_ao_id],
    )).rows[0] || null;
  }
  const jacobSender = (await pool.query(
    `SELECT sender_email, sending_domain, name FROM clients WHERE id=$1`,
    [CLIENT_ID],
  )).rows[0];

  const message = snap.message || snap;
  const paigeEmail = {
    subject: message.subject || snap.subject || null,
    body: message.body || message.text || snap.body || null,
    qualificationRecordHash: message.qualificationRecordHash || snap.qualificationRecordHash || null,
    qualificationDisposition: message.qualificationDisposition || snap.qualificationDisposition || null,
  };

  return {
    ok: true,
    stop: 'replacement_canary_review',
    sendingAuthorized: false,
    releaseSha: RELEASE_SHA,
    supersedeApprovalRef: APPROVAL_REF,
    envelope: {
      id: envelope.id,
      localDay: envelope.local_day,
      status: envelope.status,
      revision: envelope.revision,
      programId: envelope.program_id,
      itemCount: items.length,
    },
    prospect: prospect ? {
      id: prospect.id,
      name: [prospect.first_name, prospect.last_name].filter(Boolean).join(' ') || null,
      email: prospect.email,
      company: prospect.company_name,
      industry: prospect.industry,
      jobTitle: prospect.job_title,
      assignedAoId: prospect.assigned_ao_id,
    } : { prospectId: primary.prospect_id },
    maxQualification: qualification ? {
      disposition: qualification.disposition,
      recordHash: qualification.record_hash,
      decidedAt: qualification.decided_at,
      targetingRationale: qualification.record?.targetingRationale || null,
      evidence: qualification.record?.evidence || null,
      facilityContext: qualification.record?.facilityContext || null,
    } : null,
    maxExplain,
    bouncer: {
      eligible: bouncer.eligible === true,
      code: bouncer.code || null,
      verifiedAt: prospect?.email_verified_at || prospect?.verifier_checked_at || null,
      emailStatus: prospect?.email_status || null,
      method: prospect?.email_verification_method || null,
    },
    sender: {
      envelopeSender: senderPayload,
      aoCommunicationIdentity: aoIdentity,
      authorizedProgramSender: jacobSender ? {
        name: jacobSender.name,
        senderEmail: jacobSender.sender_email,
        sendingDomain: jacobSender.sending_domain,
      } : null,
    },
    paigeEmail,
    operatorNextStep: 'Review JSON only. Do not authorize envelope for send until explicit operator sign-off.',
  };
}

async function main() {
  const opts = parseArgv();
  if (!process.env.DATABASE_URL) die('database_url_missing', 'DATABASE_URL must be set (Render injects it).');
  assertSafetyEnv();

  const remote = await remoteChecks();
  const pool = require(path.join(ROOT, 'db'));
  try {
    const schemaBefore = await schemaPreflight(pool);
    let migration = { skipped: opts.skipMigrate };
    if (!opts.skipMigrate) {
      migration = { ...(await applyMigrations(pool)), schemaBefore };
      const schemaAfter = await schemaPreflight(pool);
      if (!schemaAfter.ok || !schemaAfter.activeEnvelopeIndex) {
        die('schema_incomplete', 'Schema preflight failed after migrations', schemaAfter);
      }
      migration.schemaAfter = schemaAfter;
    }
    const sending = await assertSendingDisabled(pool);
    if (!sending.ok) die('sending_guard_failed', 'Production sending protections not satisfied', sending);

    const envelopeOperator = await resolveEnvelopeOperator(pool);
    const objectiveOperator = await resolveObjectiveOperator(pool);
    let supersede = { skipped: opts.skipSupersede };
    if (!opts.skipSupersede) supersede = await supersedeRejectedEnvelope(pool, envelopeOperator);

    let preparation = { skipped: opts.skipPreparation };
    if (!opts.skipPreparation) preparation = await runShadowPreparation(pool);

    const durable = await activateConversationalObjective(pool, objectiveOperator).catch((error) => ({
      skipped: false,
      ok: false,
      error: error.code || String(error.message || error).slice(0, 200),
    }));

    const canary = await buildCanaryReview(pool);

    const report = {
      ok: canary.ok === true,
      phase: 'post_deploy_shadow_rollout_complete',
      releaseSha: RELEASE_SHA,
      remote,
      schema: schemaBefore,
      migration,
      sendingGuards: sending,
      actors: {
        envelope: { id: envelopeOperator.id, role: envelopeOperator.role },
        objective: objectiveOperator.skipped ? objectiveOperator : { id: objectiveOperator.id, role: objectiveOperator.role },
      },
      supersede,
      preparation,
      durableObjective: durable,
      REPLACEMENT_CANARY_REVIEW: canary,
    };
    console.log(JSON.stringify(report, null, 2));
    process.exitCode = report.ok ? 0 : 4;
  } finally {
    if (pool.end && process.env.PF_CLI_OWN_POOL === 'true') await pool.end();
  }
}

main().catch((error) => die(error.code || 1, String(error.message || error).slice(0, 300)));