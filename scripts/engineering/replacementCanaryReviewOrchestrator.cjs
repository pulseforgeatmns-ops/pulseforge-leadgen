#!/usr/bin/env node
'use strict';
/**
 * Anchor acquisition replacement canary (Tenant 10). Lives in the deploy tree so it survives Render instance replacement.
 *
 * Render shell (migration then canary; sending stays off):
 *   cd /opt/render/project/src   # or repo root
 *   node scripts/engineering/migrateAnchorShadowPreparationOnlyGrant.cjs --confirm-production --operator=33 --program-id=outbound_9efe7a42b887124b7533c6d5 && node scripts/engineering/replacementCanaryReviewOrchestrator.cjs --confirm-production
 *
 * Sends nothing; stops after REPLACEMENT_CANARY_REVIEW JSON.
 */
process.env.DOTENV_CONFIG_QUIET = 'true';
require('dotenv').config({ quiet: true });

const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '../..');
const TENANT_ID = '10';
const CLIENT_ID = 10;
const OPERATOR_ID = 33;
const bindingArg = (name) => process.argv.find(arg => arg.startsWith(`--${name}=`))?.slice(name.length + 3) || null;
const PROGRAM_ID = bindingArg('program-id') || 'outbound_9efe7a42b887124b7533c6d5';
const SUPERSEDE_ENVELOPE_ID = bindingArg('envelope-id') || 'daily_54ebcd884d30551f19cc0c8a';
const APP_URL = process.env.APP_URL || 'https://pulseforge-api-migration.onrender.com';
const BOUNCER_OK = new Set(['valid', 'deliverable', 'verified', 'accept_all']);
/** Operator-approved shadow allowance (shell gate only; not read from runtime env). */
const OPERATOR_BOUNCER_DAILY_CREDIT_ALLOWANCE = 20;
const OPERATOR_BOUNCER_MONTHLY_CREDIT_ALLOWANCE = 200;
const BOUNCER_CREDITS_API_URL = 'https://api.usebouncer.com/v1.1/credits';
const CREDITS_PER_BOUNCER_VERIFY = 1;

function die(message, detail, exitCode = 1) {
  const payload = { ok: false, code: 'operator_refused', message, ...(detail || {}) };
  console.error(JSON.stringify(payload, null, 2));
  process.exit(exitCode);
}

function parseMode(argv) {
  const prepareOnly = argv.includes('--prepare-replacement-canary');
  return { prepareOnly };
}

function requireFlag(argv) {
  if (!argv.includes('--confirm-production')) {
    console.log(`Usage: node scripts/engineering/replacementCanaryReviewOrchestrator.cjs --confirm-production

After policy migration and provider budgets (skips DDL migrations and API budget bootstrap):
  node scripts/engineering/replacementCanaryReviewOrchestrator.cjs --confirm-production --prepare-replacement-canary`);
    process.exit(2);
  }
}

function approvalRefForRevision(revision) {
  const short = revision && String(revision).slice(0, 8);
  if (process.env.SUPERSEDE_APPROVAL_REF) return String(process.env.SUPERSEDE_APPROVAL_REF).trim();
  return short
    ? `supersede-${SUPERSEDE_ENVELOPE_ID}-${short}`
    : `supersede-${SUPERSEDE_ENVELOPE_ID}`;
}

async function remoteChecks() {
  const checks = [];
  const add = (name, ok, detail) => checks.push({ name, ok: Boolean(ok), ...(detail !== undefined ? { detail } : {}) });
  try {
    const r = await fetch(`${APP_URL}/api/status`, { signal: AbortSignal.timeout(15000) });
    add('http_api_status', r.ok, { status: r.status });
  } catch (e) {
    add('http_api_status', false, { error: String(e.message || e).slice(0, 120) });
  }
  const { resolveDeployedRevision } = require(path.join(ROOT, 'services/maxReliability/platformRevision'));
  const rev = resolveDeployedRevision(process.env);
  add('deployed_revision', rev.ok === true, rev.ok ? { revision: rev.revision, sources: rev.sources } : { reason: rev.reason });
  const httpOk = checks.filter((c) => c.name.startsWith('http_')).every((c) => c.ok);
  return { ok: httpOk && rev.ok === true, checks, revision: rev };
}

async function schemaBaselineReadOnly(pool) {
  const baseline = [
    'acquisition_outbound_programs',
    'acquisition_outbound_envelopes',
    'acquisition_outbound_items',
    'prospects',
    'companies',
  ];
  const rows = (await pool.query(
    `SELECT relname, to_regclass('public.' || relname) IS NOT NULL AS present FROM unnest($1::text[]) relname`,
    [baseline],
  )).rows;
  const missing = rows.filter((r) => !r.present).map((r) => r.relname);
  return {
    ok: missing.length === 0,
    missingTables: missing,
    candidateDecisionsPresent: (await pool.query(
      "SELECT to_regclass('public.acquisition_candidate_decisions') IS NOT NULL AS p",
    )).rows[0]?.p === true,
    activeEnvelopeIndex: (await pool.query(
      `SELECT indexname FROM pg_indexes WHERE schemaname='public'
       AND indexname IN ('acquisition_outbound_one_active_envelope_program_day','acquisition_outbound_one_active_envelope_day')`,
    )).rows.map((r) => r.indexname),
  };
}

async function schemaRequiredAfterMigrate(pool) {
  await require(path.join(ROOT, 'utils/emailVerificationSchema')).ensureEmailVerificationColumns();
  const requiredTables = [
    'acquisition_candidate_decisions',
    'api_spend_policies',
    'api_usage_events',
    'verifier_call_log',
  ];
  const rows = (await pool.query(
    `SELECT relname, to_regclass('public.' || relname) IS NOT NULL AS present FROM unnest($1::text[]) relname`,
    [requiredTables],
  )).rows;
  const missing = rows.filter((r) => !r.present).map((r) => r.relname);
  const idx = (await pool.query(
    `SELECT 1 FROM pg_indexes WHERE indexname='acquisition_outbound_one_active_envelope_program_day'`,
  )).rows.length === 1;
  const decisionsCols = (await pool.query(
    `SELECT column_name FROM information_schema.columns
     WHERE table_name='acquisition_candidate_decisions'
       AND column_name IN ('record','record_hash','disposition')`,
  )).rows.map((r) => r.column_name);
  return {
    ok: missing.length === 0 && idx && decisionsCols.length === 3,
    missingTables: missing,
    activeEnvelopeProgramDayIndex: idx,
    acquisitionCandidateDecisionsColumns: decisionsCols.sort(),
  };
}

async function applyMigrations(pool) {
  const applied = [];
  for (const file of [
    '2026-12-02-anchor-acquisition-candidate-decisions.sql',
    '2026-12-02-anchor-envelope-program-day-index.sql',
    '2026-12-03-bouncer-api-spend.sql',
  ]) {
    const sql = fs.readFileSync(path.join(ROOT, 'migrations', file), 'utf8');
    await pool.query(sql);
    applied.push(file);
  }
  const ao = (await pool.query("SELECT to_regclass('public.ao_communication_identities') IS NOT NULL AS p")).rows[0]?.p;
  if (!ao && fs.existsSync(path.join(ROOT, 'migrations/2026-10-06-ao-mailbox-001.sql'))) {
    await pool.query(fs.readFileSync(path.join(ROOT, 'migrations/2026-10-06-ao-mailbox-001.sql'), 'utf8'));
    applied.push('2026-10-06-ao-mailbox-001.sql');
  }
  return { applied };
}

async function readProductionSendingState(pool, {
  requirePreparationOnly = true, requirePreparationEnabled = true, requireSchedulerOff = true,
} = {}) {
  const flags = {
    ANCHOR_GOVERNED_OUTBOUND_ENABLED: process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED,
    ANCHOR_GOVERNED_PREPARATION_ENABLED: process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED,
    ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED: process.env.ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED,
    ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: process.env.ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED,
    ALLOW_FIXTURE_FALLBACK: process.env.ALLOW_FIXTURE_FALLBACK,
  };
  const client = (await pool.query(
    'SELECT id, autosend_enabled, enabled_agents FROM clients WHERE id=$1',
    [CLIENT_ID],
  )).rows[0];
  const program = (await pool.query(
    'SELECT id, tenant_id, mode, policy FROM acquisition_outbound_programs WHERE id=$1 AND tenant_id=$2',
    [PROGRAM_ID, TENANT_ID],
  )).rows[0];
  if (!program) return { ok: false, failures: ['program_not_found'], flags, client, program: null };
  const policy = typeof program.policy === 'string' ? JSON.parse(program.policy) : program.policy;
  const prepOnly = policy?.preparationOnly === true;
  const {
    governedOutboundEnabledForTenant,
    governedOutboundPreparationEnabledForTenant,
  } = require(path.join(ROOT, 'services/governedOutboundTenant'));
  const outboundOn = governedOutboundEnabledForTenant(TENANT_ID);
  const prepOn = governedOutboundPreparationEnabledForTenant(TENANT_ID);
  const failures = [];
  if (outboundOn) failures.push('governed_outbound_send_enabled');
  if (client?.autosend_enabled === true) failures.push('client_autosend_enabled');
  if (program.mode !== 'shadow') failures.push(`program_mode_${program.mode}`);
  if (requirePreparationOnly && !prepOnly) failures.push('program_not_preparation_only');
  if (program.id !== PROGRAM_ID) failures.push('program_id_mismatch');
  if (flags.ANCHOR_GOVERNED_OUTBOUND_ENABLED === 'true') failures.push('env_outbound_true');
  if (flags.ALLOW_FIXTURE_FALLBACK === 'true') failures.push('fixture_fallback_enabled');
  if (requireSchedulerOff && flags.ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED === 'true') failures.push('env_outbound_scheduler_enabled');
  if (requireSchedulerOff && process.env.GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED === 'true') failures.push('env_governed_execution_clock_enabled');
  if (requirePreparationEnabled && !prepOn) failures.push('preparation_not_enabled_in_production_env');
  return {
    ok: failures.length === 0,
    failures,
    flags,
    client: { autosend_enabled: client?.autosend_enabled, enabled_agents: client?.enabled_agents },
    program: { id: program.id, mode: program.mode, preparationOnly: prepOnly },
    preparationEnabled: prepOn,
    outboundEnabled: outboundOn,
  };
}

async function assertOperator33(pool) {
  const authz = require(path.join(ROOT, 'services/maxReliability/objectiveAdmissionAuthorization'));
  const user = (await pool.query(
    'SELECT id, role, active, client_id FROM users WHERE id=$1',
    [OPERATOR_ID],
  )).rows[0];
  if (!user || !user.active || Number(user.client_id) !== CLIENT_ID) {
    die('operator_33_invalid', { userId: OPERATOR_ID });
  }
  if (!['admin', 'manager'].includes(String(user.role || '').toLowerCase())) {
    die('operator_33_role', { role: user.role });
  }
  const admission = await authz.authorizeObjectiveAdmission(pool, { id: OPERATOR_ID }, TENANT_ID);
  if (!admission.authorized) {
    die('operator_33_not_allowlisted', { reason: admission.reason || 'objective_admission_permission_absent' });
  }
  return {
    id: OPERATOR_ID,
    role: user.role,
    authorizedTenantId: TENANT_ID,
    admissionPolicy: admission.policy,
  };
}

async function loadPinnedProgram(pool) {
  const row = (await pool.query(
    'SELECT * FROM acquisition_outbound_programs WHERE id=$1 AND tenant_id=$2',
    [PROGRAM_ID, TENANT_ID],
  )).rows[0];
  if (!row) die('pinned_program_missing', { programId: PROGRAM_ID });
  return { ...row, policy: typeof row.policy === 'string' ? JSON.parse(row.policy) : row.policy };
}

function capsBlockNewPreparation(programEligibility) {
  if (!programEligibility || programEligibility.eligible) return false;
  if (programEligibility.windowBlock) return false;
  const caps = programEligibility.caps || {};
  return caps.todayRemaining === 0 || caps.totalRemaining === 0;
}

async function findResumableReplacementEnvelope(pool, programEligibility) {
  if (!capsBlockNewPreparation(programEligibility)) return null;
  const localDay = programEligibility.localDay;
  if (!localDay) return null;
  const row = (await pool.query(
    `SELECT id, status, local_day, program_id, approval_id, created_at
     FROM acquisition_outbound_envelopes
     WHERE tenant_id=$1 AND program_id=$2 AND status='frozen' AND approval_id IS NULL
       AND local_day=$3 AND id <> $4
     ORDER BY created_at DESC
     LIMIT 1`,
    [TENANT_ID, PROGRAM_ID, localDay, SUPERSEDE_ENVELOPE_ID],
  )).rows[0];
  if (!row) return null;
  const pending = (await pool.query(
    `SELECT COUNT(*)::int AS n FROM acquisition_outbound_items
     WHERE envelope_id=$1 AND status='pending'`,
    [row.id],
  )).rows[0];
  if (!pending?.n) return null;
  return { ...row, pendingItemCount: pending.n };
}

async function summarizeProgramPreparationEligibility(pool, program) {
  const { windowReason, clock } = require(path.join(ROOT, 'packages/acquisition-mission/DailyOutboundPolicy'));
  const now = new Date();
  const windowBlock = windowReason(program.policy, now, false);
  const { GovernedOutboundStore } = require(path.join(ROOT, 'services/governedOutboundStore'));
  const store = new GovernedOutboundStore(pool, TENANT_ID);
  const day = clock(now).day;
  const counts = await store.preparationCounts(program, day);
  const active = (await pool.query(
    `SELECT id, status, local_day FROM acquisition_outbound_envelopes
     WHERE tenant_id=$1 AND program_id=$2 AND status NOT IN ('cancelled','expired')
     ORDER BY created_at DESC LIMIT 3`,
    [TENANT_ID, PROGRAM_ID],
  )).rows;
  const policy = program.policy || {};
  const dailyCap = Number(policy.dailyCap);
  const totalCap = Number(policy.totalCap);
  const todayRemaining = Number.isFinite(dailyCap) ? Math.max(0, dailyCap - Number(counts?.today || 0)) : null;
  const totalRemaining = Number.isFinite(totalCap) ? Math.max(0, totalCap - Number(counts?.total || 0)) : null;
  const eligible = !windowBlock && todayRemaining > 0 && totalRemaining > 0;
  return {
    eligible,
    windowBlock,
    policyWindow: { startsAt: policy.startsAt, expiresAt: policy.expiresAt },
    localDay: day,
    preparationCounts: counts,
    caps: { dailyCap, totalCap, todayRemaining, totalRemaining },
    activeEnvelopes: active,
    mode: program.mode,
    preparationOnly: policy.preparationOnly === true,
  };
}

async function supersedePinnedEnvelope(pool, actor) {
  const env = (await pool.query(
    `SELECT * FROM acquisition_outbound_envelopes WHERE id=$1 AND tenant_id=$2 FOR SHARE`,
    [SUPERSEDE_ENVELOPE_ID, TENANT_ID],
  )).rows[0];
  if (!env) die('envelope_not_found', { envelopeId: SUPERSEDE_ENVELOPE_ID });
  if (env.program_id !== PROGRAM_ID) die('envelope_program_mismatch', { expected: PROGRAM_ID, actual: env.program_id });
  if (env.status === 'cancelled') {
    return { skipped: true, reason: 'envelope_already_superseded', envelopeId: SUPERSEDE_ENVELOPE_ID };
  }
  if (env.status === 'expired') {
    return {
      skipped: true,
      reason: 'envelope_expired_preserved',
      envelopeId: SUPERSEDE_ENVELOPE_ID,
      localDay: env.local_day,
      status: env.status,
    };
  }
  if (env.status !== 'frozen') die('envelope_not_frozen', { status: env.status });
  if (env.approval_id) die('envelope_already_authorized', { approvalId: env.approval_id });
  const { GovernedOutboundStore } = require(path.join(ROOT, 'services/governedOutboundStore'));
  const { supersedeFrozenEnvelope } = require(path.join(ROOT, 'services/governedEnvelopeSupersession'));
  const store = new GovernedOutboundStore(pool, TENANT_ID);
  const approvalRef = process.env.SUPERSEDE_APPROVAL_REF;
  const result = await supersedeFrozenEnvelope(store, {
    envelopeId: SUPERSEDE_ENVELOPE_ID,
    actor,
    approvalRef,
    reason: 'operator_supersede_rejected_canary',
    preserveManifest: true,
  });
  return {
    envelopeId: SUPERSEDE_ENVELOPE_ID,
    programId: PROGRAM_ID,
    approvalRef,
    itemCount: result.itemCount,
  };
}

const API_USAGE_PROVIDERS = ['google_gemini', 'google_places', 'hunter', 'bouncer'];

function normalizeEmailAddress(value) {
  return String(value || '').trim().toLowerCase();
}

function normalizeSendingDomain(value) {
  return String(value || '').trim().toLowerCase().replace(/^@/, '');
}

async function queryApiUsageEvents(pool, provider, sinceIso) {
  return (await pool.query(
    `SELECT id, status, reserved_usd::text, estimated_usd::text, operation, created_at
     FROM api_usage_events
     WHERE provider=$1 AND tenant_id=$2 AND created_at >= $3
     ORDER BY created_at`,
    [provider, CLIENT_ID, sinceIso],
  )).rows;
}

async function queryDailyApiUsageTotals(pool, provider) {
  return (await pool.query(
    `SELECT COALESCE(SUM(COALESCE(estimated_usd, reserved_usd)),0)::numeric(18,8) AS usd,
            count(*)::int AS n
     FROM api_usage_events
     WHERE provider=$1 AND tenant_id=$2
       AND created_at >= date_trunc('day', NOW() AT TIME ZONE 'UTC')`,
    [provider, CLIENT_ID],
  )).rows[0];
}

async function queryBouncerDailyTotals(pool) {
  return (await pool.query(
    `SELECT COALESCE(SUM(COALESCE(v.cost_credits, 0)), 0)::numeric(18,8) AS credits, count(*)::int AS n
     FROM verifier_call_log v
     INNER JOIN prospects p ON p.id = v.prospect_id
     WHERE p.client_id=$1 AND lower(v.vendor) LIKE '%bouncer%'
       AND v.called_at >= date_trunc('day', NOW() AT TIME ZONE 'UTC')`,
    [CLIENT_ID],
  )).rows[0];
}

async function queryBouncerMonthlyTotals(pool) {
  return (await pool.query(
    `SELECT count(*)::int AS n,
            COALESCE(SUM(COALESCE(v.cost_credits, 0)), 0)::numeric(18,8) AS credits
     FROM verifier_call_log v
     INNER JOIN prospects p ON p.id = v.prospect_id
     WHERE p.client_id=$1 AND lower(v.vendor) LIKE '%bouncer%'
       AND v.called_at >= date_trunc('month', NOW() AT TIME ZONE 'UTC')`,
    [CLIENT_ID],
  )).rows[0];
}

async function fetchBouncerAccountCredits() {
  const apiKey = String(process.env.BOUNCER_API_KEY || '').trim();
  if (!apiKey) return { ok: false, reason: 'missing_api_key' };
  try {
    const response = await fetch(BOUNCER_CREDITS_API_URL, {
      method: 'GET',
      headers: { 'x-api-key': apiKey },
      signal: AbortSignal.timeout(15000),
    });
    const body = await response.json().catch(() => null);
    if (!response.ok) {
      return { ok: false, reason: 'credits_http_error', status: response.status, body };
    }
    const credits = Number(body?.credits);
    if (!Number.isFinite(credits)) {
      return { ok: false, reason: 'credits_payload_invalid', body };
    }
    return { ok: true, credits, source: BOUNCER_CREDITS_API_URL };
  } catch (e) {
    return { ok: false, reason: String(e.message || e).slice(0, 160) };
  }
}

async function queryMonthlyApiUsageTotals(pool, provider) {
  return (await pool.query(
    `SELECT count(*)::int AS n,
            COALESCE(SUM(COALESCE(estimated_usd, reserved_usd)),0)::numeric(18,8) AS usd
     FROM api_usage_events
     WHERE provider=$1 AND tenant_id=$2
       AND created_at >= date_trunc('month', NOW() AT TIME ZONE 'UTC')`,
    [provider, CLIENT_ID],
  )).rows[0];
}

async function snapshotProviderUsage(pool, sinceIso) {
  const policyRowCount = (await pool.query(
    'SELECT count(*)::int n FROM api_spend_policy_changes WHERE created_at >= $1',
    [sinceIso],
  )).rows[0]?.n ?? 0;
  const apiProviders = {};
  for (const provider of API_USAGE_PROVIDERS) {
    const events = await queryApiUsageEvents(pool, provider, sinceIso);
    const policy = (await pool.query(
      `SELECT provider, paused, daily_request_limit, monthly_request_limit, daily_usd_limit, monthly_usd_limit
       FROM api_spend_policies WHERE provider=$1`,
      [provider],
    )).rows[0] || null;
    apiProviders[provider] = {
      events,
      policy,
      dailyTotals: await queryDailyApiUsageTotals(pool, provider),
      monthlyTotals: await queryMonthlyApiUsageTotals(pool, provider),
    };
  }
  const bouncerEvents = (await pool.query(
    `SELECT v.id, v.status, v.cost_credits::text, v.called_at, v.prospect_id, v.email
     FROM verifier_call_log v
     INNER JOIN prospects p ON p.id = v.prospect_id
     WHERE p.client_id=$1 AND lower(v.vendor) LIKE '%bouncer%' AND v.called_at >= $2
     ORDER BY v.called_at`,
    [CLIENT_ID, sinceIso],
  )).rows;
  const bouncerDailyCredits = await queryBouncerDailyTotals(pool);
  const bouncerMonthlyCredits = await queryBouncerMonthlyTotals(pool);
  return {
    policyRowCount,
    apiProviders,
    bouncer: { events: bouncerEvents, dailyTotals: bouncerDailyCredits, monthlyTotals: bouncerMonthlyCredits },
  };
}

async function establishApiProviderBudgets(pool) {
  const providers = {};
  const blockers = [];
  for (const provider of API_USAGE_PROVIDERS) {
    const policy = (await pool.query(
      `SELECT provider, paused, daily_request_limit, monthly_request_limit, daily_usd_limit, monthly_usd_limit
       FROM api_spend_policies WHERE provider=$1`,
      [provider],
    )).rows[0] || null;
    const dailyTotals = await queryDailyApiUsageTotals(pool, provider);
    const monthlyTotals = await queryMonthlyApiUsageTotals(pool, provider);
    if (!policy) {
      blockers.push({ provider, code: 'no_api_spend_policy_row' });
      providers[provider] = { reconciled: false, reason: 'no_api_spend_policy_row' };
      continue;
    }
    const violations = [];
    if (policy.paused === true) violations.push('provider_paused');
    if (provider === 'hunter' && (policy.daily_request_limit == null || policy.monthly_request_limit == null)) {
      violations.push('hunter_request_limits_required');
    }
    if (policy.daily_request_limit != null && Number(dailyTotals.n) >= Number(policy.daily_request_limit)) {
      violations.push('daily_request_limit_exhausted');
    }
    if (policy.monthly_request_limit != null && Number(monthlyTotals.n) >= Number(policy.monthly_request_limit)) {
      violations.push('monthly_request_limit_exhausted');
    }
    if (policy.daily_usd_limit != null && Number(dailyTotals.usd) >= Number(policy.daily_usd_limit)) {
      violations.push('daily_usd_limit_exhausted');
    }
    if (policy.monthly_usd_limit != null && Number(monthlyTotals.usd) >= Number(policy.monthly_usd_limit)) {
      violations.push('monthly_usd_limit_exhausted');
    }
    if (violations.length) {
      blockers.push({ provider, code: violations.join(','), dailyTotals, monthlyTotals });
      providers[provider] = { reconciled: false, violations, policy: { paused: policy.paused } };
      continue;
    }
    providers[provider] = {
      reconciled: true,
      dailyTotals,
      monthlyTotals,
      policy: {
        paused: policy.paused,
        daily_request_limit: policy.daily_request_limit,
        monthly_request_limit: policy.monthly_request_limit,
        daily_usd_limit: policy.daily_usd_limit != null ? String(policy.daily_usd_limit) : null,
        monthly_usd_limit: policy.monthly_usd_limit != null ? String(policy.monthly_usd_limit) : null,
      },
    };
  }
  return { established: blockers.length === 0, blockers, providers };
}

async function establishBouncerVerificationBudget(pool) {
  const applicationRuntime = {
    enforcesBouncerCreditLimitsBeforeProviderCall: true,
    preCallGates: [
      'anchorResearchProviderPause.assertResearchProviderAllowed(bouncer)',
      'BOUNCER_ENABLED',
      'BOUNCER_API_KEY',
      'apiSpendControl.reserveApiCall(bouncer, tenant 10) before HTTP (20 daily / 200 monthly)',
      'emailVerifier.verifyEmailScoped in_process_cache_24h',
    ],
    notEnforcedByApplication: [
      'OPERATOR_BOUNCER_* shell allowance (orchestrator preflight only)',
      'BOUNCER_DAILY_* environment variables',
    ],
    postCallLedger: 'api_usage_events reserve/settle + verifier_call_log',
  };
  const bouncerEnabled = String(process.env.BOUNCER_ENABLED || '').toLowerCase() === 'true';
  const apiKeyPresent = Boolean(String(process.env.BOUNCER_API_KEY || '').trim());
  const dailyTotals = await queryBouncerDailyTotals(pool);
  const monthlyTotals = await queryBouncerMonthlyTotals(pool);
  if (!bouncerEnabled || !apiKeyPresent) {
    return {
      established: true,
      paidPath: false,
      mode: 'mx_fallback',
      applicationRuntime,
      dailyTotals,
      monthlyTotals,
      reconciliation: 'no_paid_bouncer_path',
    };
  }
  let paidAllowed = { ok: true, code: null };
  try {
    const { withResearchProviderScope, assertResearchProviderAllowed } = require(path.join(ROOT, 'utils/anchorResearchProviderPause'));
    withResearchProviderScope(TENANT_ID, () => assertResearchProviderAllowed('bouncer', TENANT_ID));
  } catch (e) {
    paidAllowed = { ok: false, code: e.code || String(e.message || e).slice(0, 120) };
  }
  if (!paidAllowed.ok) {
    return {
      established: false,
      blocker: 'bouncer_paid_verification_not_authorized',
      applicationRuntime,
      paidAllowed,
      dailyTotals,
      monthlyTotals,
    };
  }
  const accountCreditsBefore = await fetchBouncerAccountCredits();
  if (!accountCreditsBefore.ok) {
    return {
      established: false,
      blocker: 'bouncer_account_credits_unreadable',
      applicationRuntime,
      accountCreditsBefore,
      dailyTotals,
      monthlyTotals,
      paidAllowed,
    };
  }
  const dailyCalls = Number(dailyTotals.n);
  const monthlyCalls = Number(monthlyTotals.n);
  const headroomDaily = OPERATOR_BOUNCER_DAILY_CREDIT_ALLOWANCE - dailyCalls;
  const headroomMonthly = OPERATOR_BOUNCER_MONTHLY_CREDIT_ALLOWANCE - monthlyCalls;
  const operatorAllowance = {
    daily: OPERATOR_BOUNCER_DAILY_CREDIT_ALLOWANCE,
    monthly: OPERATOR_BOUNCER_MONTHLY_CREDIT_ALLOWANCE,
    creditsPerVerify: CREDITS_PER_BOUNCER_VERIFY,
    subjectToOperatorApproval: true,
  };
  if (headroomDaily < CREDITS_PER_BOUNCER_VERIFY || headroomMonthly < CREDITS_PER_BOUNCER_VERIFY) {
    return {
      established: false,
      blocker: 'operator_bouncer_allowance_exhausted',
      applicationRuntime,
      operatorAllowance,
      dailyTotals,
      monthlyTotals,
      headroomDaily,
      headroomMonthly,
      paidAllowed,
      accountCreditsBefore,
    };
  }
  if (accountCreditsBefore.credits < CREDITS_PER_BOUNCER_VERIFY) {
    return {
      established: false,
      blocker: 'bouncer_account_insufficient_credits',
      applicationRuntime,
      operatorAllowance,
      accountCreditsBefore,
      dailyTotals,
      monthlyTotals,
      paidAllowed,
    };
  }
  return {
    established: true,
    paidPath: true,
    mode: 'bouncer_paid',
    applicationRuntime,
    operatorAllowance,
    dailyTotals,
    monthlyTotals,
    headroomDaily,
    headroomMonthly,
    accountCreditsBefore,
    paidAllowed,
    reconciliation: 'operator_allowance_plus_verifier_ledger_plus_account_credits',
  };
}

async function runNonMutatingPrerequisites(pool) {
  const controlLoopSignature = assertControlLoopSignature();
  const apiProviderBudgets = await establishApiProviderBudgets(pool);
  if (!apiProviderBudgets.established) {
    die('api_provider_budget_preflight_blocked', apiProviderBudgets);
  }
  const bouncerVerificationBudget = await establishBouncerVerificationBudget(pool);
  if (!bouncerVerificationBudget.established) {
    die('bouncer_verification_budget_preflight_blocked', bouncerVerificationBudget);
  }
  return { controlLoopSignature, apiProviderBudgets, bouncerVerificationBudget };
}

function reconcileApiProvider(provider, beforeSnap, afterSnap) {
  const before = beforeSnap.apiProviders[provider];
  const after = afterSnap.apiProviders[provider];
  const deltaEvents = after.events.length - before.events.length;
  const policy = after.policy;
  if (!policy) {
    return {
      reconciled: false,
      reason: 'no_api_spend_policy_row',
      deltaEvents,
      withinLimits: deltaEvents === 0,
    };
  }
  const stuck = after.events.filter((r) => r.status === 'reserved');
  const limitViolations = [];
  if (policy.paused === true) limitViolations.push('provider_paused');
  if (policy.daily_request_limit != null && Number(after.dailyTotals.n) > Number(policy.daily_request_limit)) {
    limitViolations.push('daily_request_limit');
  }
  if (policy.monthly_request_limit != null && Number(after.monthlyTotals.n) > Number(policy.monthly_request_limit)) {
    limitViolations.push('monthly_request_limit');
  }
  if (policy.daily_usd_limit != null && Number(after.dailyTotals.usd) > Number(policy.daily_usd_limit)) {
    limitViolations.push('daily_usd_limit');
  }
  if (policy.monthly_usd_limit != null && Number(after.monthlyTotals.usd) > Number(policy.monthly_usd_limit)) {
    limitViolations.push('monthly_usd_limit');
  }
  return {
    reconciled: true,
    deltaEvents,
    stuckReserved: stuck.map((r) => r.id),
    withinLimits: limitViolations.length === 0 && stuck.length === 0,
    limitViolations,
    dailyTotals: after.dailyTotals,
    monthlyTotals: after.monthlyTotals,
    policy: {
      paused: policy.paused,
      daily_request_limit: policy.daily_request_limit,
      monthly_request_limit: policy.monthly_request_limit,
      daily_usd_limit: policy.daily_usd_limit != null ? String(policy.daily_usd_limit) : null,
      monthly_usd_limit: policy.monthly_usd_limit != null ? String(policy.monthly_usd_limit) : null,
    },
  };
}

function reconcileBouncerUsage(beforeSnap, afterSnap, bouncerBudget) {
  const deltaEvents = afterSnap.bouncer.events.length - beforeSnap.bouncer.events.length;
  const deltaCredits = afterSnap.bouncer.events.reduce((sum, row) => sum + Number(row.cost_credits || 0), 0)
    - beforeSnap.bouncer.events.reduce((sum, row) => sum + Number(row.cost_credits || 0), 0);
  if (!bouncerBudget?.established) {
    return { reconciled: false, reason: 'bouncer_budget_missing', deltaEvents, deltaCredits };
  }
  if (!bouncerBudget.paidPath) {
    if (deltaEvents > 0) {
      die('unexpected_bouncer_paid_verification_calls', {
        deltaEvents,
        deltaCredits,
        mode: bouncerBudget.mode,
      });
    }
    return {
      reconciled: true,
      mode: bouncerBudget.mode,
      deltaEvents,
      deltaCredits,
      withinLimits: true,
      dailyTotals: afterSnap.bouncer.dailyTotals,
    };
  }
  const allowance = bouncerBudget.operatorAllowance;
  const afterCallsDaily = Number(afterSnap.bouncer.dailyTotals.n);
  const afterCallsMonthly = Number(afterSnap.bouncer.monthlyTotals?.n ?? 0);
  const violations = [];
  if (allowance) {
    if (afterCallsDaily > allowance.daily) violations.push('operator_daily_allowance_exceeded');
    if (afterCallsMonthly > allowance.monthly) violations.push('operator_monthly_allowance_exceeded');
    if (deltaEvents > bouncerBudget.headroomDaily) violations.push('operator_daily_headroom_exceeded');
    if (deltaEvents > bouncerBudget.headroomMonthly) violations.push('operator_monthly_headroom_exceeded');
  }
  return {
    reconciled: true,
    mode: bouncerBudget.mode,
    deltaEvents,
    deltaCredits,
    withinLimits: violations.length === 0,
    violations,
    operatorAllowance: allowance || null,
    dailyTotals: afterSnap.bouncer.dailyTotals,
    monthlyTotals: afterSnap.bouncer.monthlyTotals,
    accountCreditsAfter: null,
  };
}

async function finalizeBouncerReconciliation(bouncerRow, bouncerBudget) {
  if (!bouncerBudget?.paidPath) return bouncerRow;
  const accountCreditsAfter = await fetchBouncerAccountCredits();
  const spent = Number(bouncerBudget.accountCreditsBefore?.credits) - Number(accountCreditsAfter?.credits);
  const row = { ...bouncerRow, accountCreditsAfter };
  if (accountCreditsAfter.ok && spent > bouncerRow.deltaEvents * CREDITS_PER_BOUNCER_VERIFY + 0.001) {
    row.withinLimits = false;
    row.violations = [...(row.violations || []), 'account_credits_delta_exceeds_observed_calls'];
  }
  if (accountCreditsAfter.ok && accountCreditsAfter.credits < 0) {
    row.withinLimits = false;
    row.violations = [...(row.violations || []), 'negative_account_credits'];
  }
  return row;
}

async function assertUsageWithinLimits(before, after, bouncerBudget) {
  if (after.policyRowCount > before.policyRowCount) {
    die('api_spend_policy_changed_during_preparation', { before: before.policyRowCount, after: after.policyRowCount });
  }
  const reconciliation = { unreconciledProviders: [], providers: {} };
  for (const provider of API_USAGE_PROVIDERS) {
    const row = reconcileApiProvider(provider, before, after);
    reconciliation.providers[provider] = row;
    if (!row.reconciled) reconciliation.unreconciledProviders.push(provider);
    if (row.reconciled && !row.withinLimits) {
      die('provider_usage_exceeds_authorized_limits', { provider, ...row });
    }
    if (!row.reconciled && row.deltaEvents > 0) {
      die('provider_usage_unreconciled', { provider, unreconciledProviders: [provider], providers: { [provider]: row } });
    }
  }
  let bouncerRow = reconcileBouncerUsage(before, after, bouncerBudget);
  bouncerRow = await finalizeBouncerReconciliation(bouncerRow, bouncerBudget);
  reconciliation.providers.bouncer = bouncerRow;
  if (!bouncerRow.reconciled) reconciliation.unreconciledProviders.push('bouncer');
  if (bouncerRow.reconciled && !bouncerRow.withinLimits) {
    die('bouncer_verification_budget_exceeded_during_preparation', { provider: 'bouncer', ...bouncerRow });
  }
  if (!bouncerRow.reconciled) {
    die('bouncer_usage_unreconciled', {
      provider: 'bouncer',
      unreconciledProviders: reconciliation.unreconciledProviders,
      providers: reconciliation.providers,
    });
  }
  return reconciliation;
}

function assertControlLoopSignature() {
  const srcPath = path.join(ROOT, 'services/maxOutboundControlLoop.js');
  const src = fs.readFileSync(srcPath, 'utf8');
  const needles = [
    'async function runMaxOutboundControlLoop(options = {})',
    'const programEarly = options.program || null',
    'const seedTenantId = options.tenantId',
    'options.pool',
    'options.execute',
  ];
  const missing = needles.filter((needle) => !src.includes(needle));
  if (missing.length) die('control_loop_signature_mismatch', { missing, srcPath });
  const mod = require(path.join(ROOT, 'services/maxOutboundControlLoop'));
  if (typeof mod.runMaxOutboundControlLoop !== 'function') {
    die('control_loop_export_missing', { export: 'runMaxOutboundControlLoop' });
  }
  return { ok: true, export: 'runMaxOutboundControlLoop', scopedOptions: ['pool', 'tenantId', 'program', 'execute'] };
}

async function runScopedShadowPreparation(pool, program, prerequisites) {
  const prepStart = new Date().toISOString();
  const usageBefore = await snapshotProviderUsage(pool, prepStart);
  const { runMaxOutboundControlLoop } = require(path.join(ROOT, 'services/maxOutboundControlLoop'));
  const result = await runMaxOutboundControlLoop({
    pool,
    tenantId: TENANT_ID,
    program,
    execute: true,
    logger: { log() {}, warn() {}, error() {} },
  });
  const usageAfter = await snapshotProviderUsage(pool, prepStart);
  const providerReconciliation = await assertUsageWithinLimits(
    usageBefore,
    usageAfter,
    prerequisites.bouncerVerificationBudget,
  );
  if (Number(result.sent || 0) > 0) die('unexpected_send', { sent: result.sent });
  if (result.programId && result.programId !== PROGRAM_ID) {
    die('preparation_program_drift', { expected: PROGRAM_ID, actual: result.programId });
  }
  return {
    programId: PROGRAM_ID,
    tenantId: TENANT_ID,
    halted: result.halted || null,
    preparedAdded: result.preparedAdded ?? null,
    pendingPrepared: result.pendingPrepared ?? null,
    prepareSkippedReason: result.prepareSkippedReason ?? null,
    sent: result.sent ?? 0,
    controlLoopSignature: prerequisites.controlLoopSignature,
    providerReconciliation,
  };
}

async function correlatedBouncerEvidence(pool, prospect, itemEmail) {
  const { evaluateEmailVerificationFreshness } = require(path.join(ROOT, 'utils/emailVerificationFreshness'));
  const targetEmail = String(itemEmail || prospect?.email || '').trim().toLowerCase();
  if (!prospect?.id || !targetEmail) {
    return { ok: false, code: 'recipient_missing' };
  }
  if (String(prospect.email || '').trim().toLowerCase() !== targetEmail) {
    return { ok: false, code: 'prospect_item_email_mismatch', itemEmail: targetEmail, prospectEmail: prospect.email };
  }
  const freshness = evaluateEmailVerificationFreshness(prospect, { now: Date.now() });
  const logs = (await pool.query(
    `SELECT id, vendor, email, status, called_at, cost_credits::text, prospect_id
     FROM verifier_call_log
     WHERE lower(email)=lower($2) AND lower(vendor) LIKE '%bouncer%'
       AND (prospect_id=$1 OR prospect_id IS NULL)
     ORDER BY called_at DESC LIMIT 10`,
    [prospect.id, targetEmail],
  )).rows;
  const successLog = logs.find((l) => BOUNCER_OK.has(String(l.status || '').toLowerCase()));
  const verifiedAt = freshness.verifiedAt ? Date.parse(freshness.verifiedAt) : null;
  const logAt = successLog?.called_at ? Date.parse(successLog.called_at) : null;
  const timestampsAlign = verifiedAt && logAt && Math.abs(verifiedAt - logAt) <= 120000;
  const ok = freshness.eligible === true && Boolean(successLog) && timestampsAlign;
  return {
    ok,
    freshness,
    successLog: successLog || null,
    correlatedLogs: logs,
    timestampsAlign,
  };
}

async function buildCanaryReview(pool, { allowPinned = false } = {}) {
  const envelope = (await pool.query(
    `SELECT * FROM acquisition_outbound_envelopes
     WHERE tenant_id=$1 AND program_id=$2 AND status='frozen' AND approval_id IS NULL
       ${allowPinned ? 'AND id=$3' : ''}
     ORDER BY created_at DESC LIMIT 1`,
    allowPinned ? [TENANT_ID, PROGRAM_ID, SUPERSEDE_ENVELOPE_ID] : [TENANT_ID, PROGRAM_ID],
  )).rows[0];
  if (!envelope) return { ok: false, reason: 'no_replacement_frozen_envelope' };
  if (!allowPinned && envelope.id === SUPERSEDE_ENVELOPE_ID) {
    return { ok: false, reason: 'superseded_envelope_still_active', envelopeId: envelope.id };
  }

  const items = (await pool.query(
    `SELECT * FROM acquisition_outbound_items WHERE envelope_id=$1 AND status='pending' ORDER BY id`,
    [envelope.id],
  )).rows;
  const primary = items[0];
  if (!primary) return { ok: false, reason: 'no_pending_items', envelopeId: envelope.id };

  const prospect = (await pool.query(
    `SELECT p.*, c.name AS company_name, c.industry
     FROM prospects p JOIN companies c ON c.id=p.company_id AND c.client_id=p.client_id
     WHERE p.id::text=$1 AND p.client_id=$2 AND p.company_id::text=$3 LIMIT 1`,
    [String(primary.prospect_id), CLIENT_ID, String(primary.company_id)],
  )).rows[0];

  const { latestDecision } = require(path.join(ROOT, 'services/acquisitionCandidateDecision'));
  const { retrieveAcquisitionCandidateExplanation } = require(path.join(ROOT, 'packages/max/workspace/AcquisitionCandidateExplainability'));
  const { evaluateOutreachMessage } = require(path.join(ROOT, 'services/outreachMessageEvaluation'));
  const { resolveOutboundSenderForProspect } = require(path.join(ROOT, 'utils/aoCommunicationIdentity'));
  const { getTenantBusinessKnowledge } = require(path.join(ROOT, 'services/tenantBusinessKnowledge'));

  let qualification = null;
  let maxExplain = null;
  if (primary.candidate_id) {
    qualification = await latestDecision(pool, { tenantId: TENANT_ID, candidateId: String(primary.candidate_id) });
    try {
      maxExplain = await retrieveAcquisitionCandidateExplanation(pool, {
        tenantId: TENANT_ID,
        candidateId: String(primary.candidate_id),
      });
    } catch (e) {
      maxExplain = { error: e.code || String(e.message || e).slice(0, 160) };
    }
  }

  const snap = primary.snapshot || {};
  const message = snap.message || snap;
  const paigeSubject = String(message.subject || snap.subject || '').trim();
  const paigeBody = String(message.body || message.text || snap.body || '').trim();
  const snapHash = message.qualificationRecordHash || snap.qualificationRecordHash || null;
  const recordHash = qualification?.record_hash || null;
  const hashMatch = snapHash && recordHash && snapHash === recordHash;

  const record = qualification?.record || {};
  const { hasSubstantiveBuyerEvidence } = require(path.join(ROOT, 'services/acquisitionFacilityBuyerQualification'));
  const { evaluateTargetingRationale } = require(path.join(ROOT, 'utils/targetingRationaleGate'));
  const buyerEvidenceOk = hasSubstantiveBuyerEvidence(record.evidence || []);
  const targetingOk = evaluateTargetingRationale({ disposition: qualification?.disposition,
    record, tenantId: TENANT_ID, missionKind: 'facility_buyer' }).allowed;
  const facilityContext = record.facilityContext || prospect?.acquisition_metadata?.facilityContext || {};
  const messageEval = evaluateOutreachMessage(
    { subject: paigeSubject, body: paigeBody },
    {
      targetingRationale: record.targetingRationale || prospect?.acquisition_metadata?.targetingRationale,
      facilityContext,
      facilityType: facilityContext.vertical,
      greetingName: prospect?.first_name,
      tenantKnowledge: getTenantBusinessKnowledge(TENANT_ID),
      evidenceStatements: (record.evidence || []).map((e) => e.statement).filter(Boolean),
    },
  );

  const bouncer = await correlatedBouncerEvidence(pool, prospect, primary.email);
  const clientSender = (await pool.query(
    'SELECT name, sender_email, sending_domain FROM clients WHERE id=$1',
    [CLIENT_ID],
  )).rows[0];
  const frozenSender = (snap.sender && typeof snap.sender === 'object') ? snap.sender : {};
  const senderResolution = prospect
    ? await resolveOutboundSenderForProspect(pool, {
      assignedAoId: prospect.assigned_ao_id,
      tenantId: TENANT_ID,
      fallbackSender: clientSender ? {
        senderEmail: clientSender.sender_email,
        senderName: clientSender.name,
        sendingDomain: clientSender.sending_domain,
      } : null,
    })
    : null;
  const { isAuthorizedOutboundSenderResolution } = require(path.join(ROOT, 'utils/aoCommunicationIdentity'));
  const resolvedSenderShape = senderResolution?.sender || null;
  const resolvedSenderEmail = normalizeEmailAddress(resolvedSenderShape?.senderEmail);
  const authorizedSenderResolution = isAuthorizedOutboundSenderResolution(senderResolution);
  const frozenSenderEmail = normalizeEmailAddress(frozenSender.senderEmail);
  const frozenSenderName = String(frozenSender.senderName || '').trim();
  const frozenSendingDomain = normalizeSendingDomain(frozenSender.sendingDomain);
  const resolvedSendingDomain = normalizeSendingDomain(resolvedSenderShape?.sendingDomain);
  const frozenSenderMatchesResolution = authorizedSenderResolution
    && Boolean(frozenSenderEmail)
    && resolvedSenderEmail === frozenSenderEmail
    && (!frozenSenderName || String(resolvedSenderShape?.senderName || '').trim() === frozenSenderName)
    && (!frozenSendingDomain || resolvedSendingDomain === frozenSendingDomain);

  const pursue = qualification?.disposition === 'pursue';
  const reviewOk = pursue
    && buyerEvidenceOk && targetingOk
    && items.length === 1
    && Boolean(prospect)
    && String(primary.email).trim().toLowerCase() === String(prospect?.email || '').trim().toLowerCase()
    && (!qualification?.prospect_id || String(qualification.prospect_id) === String(primary.prospect_id))
    && (!qualification?.company_id || String(qualification.company_id) === String(primary.company_id))
    && bouncer.ok === true
    && messageEval.ok === true
    && hashMatch === true
    && paigeSubject.length > 0
    && paigeBody.length > 0
    && authorizedSenderResolution
    && frozenSenderMatchesResolution;

  return {
    ok: reviewOk,
    stop: 'replacement_canary_review',
    sendingAuthorized: false,
    envelope: {
      id: envelope.id,
      programId: envelope.program_id,
      localDay: envelope.local_day,
      revision: envelope.revision,
      status: envelope.status,
    },
    prospect: prospect && {
      id: prospect.id,
      name: [prospect.first_name, prospect.last_name].filter(Boolean).join(' ') || null,
      email: prospect.email,
      company: prospect.company_name,
      industry: prospect.industry,
      jobTitle: prospect.job_title,
    },
    maxQualification: qualification && {
      disposition: qualification.disposition,
      recordHash: qualification.record_hash,
      targetingRationale: record.targetingRationale,
      evidence: record.evidence,
      facilityContext,
    },
    maxExplain,
    bouncer,
    messageEvaluation: messageEval,
    artifactHashes: { snapshotQualificationRecordHash: snapHash, persistedRecordHash: recordHash, match: hashMatch },
    sender: {
      resolvedAuthorizedSenderEmail: authorizedSenderResolution ? resolvedSenderEmail : null,
      authorizedSenderResolution,
      frozenSenderMatchesResolution,
      resolution: senderResolution,
      frozenEnvelopeSender: frozenSender,
      clientProgramSender: clientSender,
    },
    paigeEmail: { subject: paigeSubject, body: paigeBody },
    gates: {
      pursue,
      buyerEvidenceOk,
      targetingOk,
      bouncerOk: bouncer.ok,
      messageEvalOk: messageEval.ok,
      hashesMatch: hashMatch,
      paigeComplete: paigeSubject.length > 0 && paigeBody.length > 0,
      authorizedSenderResolution,
      frozenSenderMatchesResolution,
    },
  };
}

async function main() {
  requireFlag(process.argv);
  const { prepareOnly } = parseMode(process.argv);
  const reviewCurrent = process.argv.includes('--review-current');
  const supersedeCurrent = process.argv.includes('--supersede-current');
  if (reviewCurrent || supersedeCurrent) {
    if (!bindingArg('program-id') || !bindingArg('envelope-id') || (reviewCurrent && supersedeCurrent)) {
      die('exact_current_bindings_required');
    }
    if (!process.env.DATABASE_URL) die('database_url_missing');
    const pool = require(path.join(ROOT, 'db'));
    try {
      const sending = await readProductionSendingState(pool, {
        requirePreparationOnly: false, requirePreparationEnabled: false, requireSchedulerOff: false,
      });
      if (!sending.ok) die('production_sending_enabled', sending);
      const program = await loadPinnedProgram(pool);
      if (program.mode !== 'shadow' || program.policy?.preparationOnly === true) die('send_capable_shadow_grant_required');
      const envelope = (await pool.query('SELECT * FROM acquisition_outbound_envelopes WHERE id=$1 AND tenant_id=$2 AND program_id=$3',
        [SUPERSEDE_ENVELOPE_ID, TENANT_ID, PROGRAM_ID])).rows[0];
      if (!envelope || envelope.status !== 'frozen' || envelope.approval_id) die('unapproved_frozen_envelope_required');
      const review = await buildCanaryReview(pool, { allowPinned: true });
      if (!supersedeCurrent) { console.log(JSON.stringify({ mode: 'review_current', review }, null, 2)); return; }
      const approvalRef = bindingArg('approval-ref');
      if (!approvalRef || !approvalRef.trim()) die('supersede_approval_ref_required');
      const actor = await assertOperator33(pool);
      process.env.SUPERSEDE_APPROVAL_REF = approvalRef;
      const supersede = await supersedePinnedEnvelope(pool, actor);
      console.log(JSON.stringify({ mode: 'supersede_current', supersede, previousReview: review,
        sendingAuthorized: false, next: 'Run fresh governed shadow preparation; review its new envelope before activation.' }, null, 2));
      return;
    } finally { await pool.end(); }
  }
  if (!process.env.DATABASE_URL) die('database_url_missing');
  if (!fs.existsSync(path.join(ROOT, 'server.js'))) die('app_root_invalid', { expected: ROOT });

  const pool = require(path.join(ROOT, 'db'));
  const { ensureApiUsageSchema } = require(path.join(ROOT, 'utils/apiSpendControl'));
  await ensureApiUsageSchema(pool);
  const sendingBefore = await readProductionSendingState(pool);
  if (!sendingBefore.ok) die('production_sending_enabled', sendingBefore);

  const baseline = await schemaBaselineReadOnly(pool);
  if (!baseline.ok) die('baseline_schema_missing', baseline);

  const actor = await assertOperator33(pool);
  let remote = null;
  let releaseSha = null;
  let approvalRef = null;
  let migration = { skipped: true, reason: 'prepare_replacement_canary' };
  let schemaAfter = null;

  if (prepareOnly) {
    schemaAfter = await schemaRequiredAfterMigrate(pool);
    if (!schemaAfter.ok) die('schema_incomplete', schemaAfter);
    const { resolveDeployedRevision } = require(path.join(ROOT, 'services/maxReliability/platformRevision'));
    const rev = resolveDeployedRevision(process.env);
    releaseSha = rev.ok ? rev.revision : null;
    approvalRef = releaseSha ? approvalRefForRevision(releaseSha) : null;
    if (approvalRef) process.env.SUPERSEDE_APPROVAL_REF = approvalRef;
  } else {
    remote = await remoteChecks();
    if (!remote.ok) die('remote_preflight_failed', { remote });
    releaseSha = remote.revision.revision;
    approvalRef = approvalRefForRevision(releaseSha);
    process.env.SUPERSEDE_APPROVAL_REF = approvalRef;
    migration = await applyMigrations(pool);
    schemaAfter = await schemaRequiredAfterMigrate(pool);
    if (!schemaAfter.ok) die('schema_after_migrate_failed', schemaAfter);
  }

  const program = await loadPinnedProgram(pool);
  const programEligibility = await summarizeProgramPreparationEligibility(pool, program);
  let resumableEnvelope = null;
  if (!programEligibility.eligible) {
    if (prepareOnly) {
      resumableEnvelope = await findResumableReplacementEnvelope(pool, programEligibility);
    }
    if (!resumableEnvelope) {
      die('program_not_eligible_for_preparation', { programEligibility });
    }
  }
  const prerequisites = await runNonMutatingPrerequisites(pool);
  const supersede = await supersedePinnedEnvelope(pool, actor);
  let preparation;
  if (resumableEnvelope) {
    preparation = {
      skipped: true,
      reason: 'resume_existing_frozen_envelope',
      envelopeId: resumableEnvelope.id,
      localDay: resumableEnvelope.local_day,
      pendingItemCount: resumableEnvelope.pendingItemCount,
    };
  } else {
    preparation = await runScopedShadowPreparation(pool, program, prerequisites);
  }
  let acquisitionRepair = null;
  if (prepareOnly) {
    const { repairReplacementCanaryAcquisitionPath } = require(path.join(ROOT, 'services/replacementCanaryAcquisitionRepair'));
    acquisitionRepair = await repairReplacementCanaryAcquisitionPath(pool, {
      tenantId: TENANT_ID,
      programId: PROGRAM_ID,
      clientId: CLIENT_ID,
      supersedeEnvelopeId: SUPERSEDE_ENVELOPE_ID,
    });
  }
  const REPLACEMENT_CANARY_REVIEW = await buildCanaryReview(pool);

  const exitCode = REPLACEMENT_CANARY_REVIEW.ok ? 0 : 4;
  console.log(JSON.stringify({
    ok: REPLACEMENT_CANARY_REVIEW.ok === true,
    mode: prepareOnly ? 'prepare_replacement_canary' : 'full_rollout',
    releaseSha,
    approvalRef,
    remote,
    sendingGuards: { verifiedBeforeOverrides: true, ...sendingBefore },
    operator: { id: OPERATOR_ID, admissionPolicy: actor.admissionPolicy },
    schema: { baseline, afterMigrate: schemaAfter },
    migration,
    programEligibility,
    resumeEnvelope: resumableEnvelope ? {
      id: resumableEnvelope.id,
      localDay: resumableEnvelope.local_day,
      pendingItemCount: resumableEnvelope.pendingItemCount,
    } : null,
    prerequisites,
    supersede,
    preparation,
    acquisitionRepair,
    REPLACEMENT_CANARY_REVIEW,
  }, null, 2));
  process.exit(exitCode);
}

if (require.main === module) {
  main().catch((e) => {
    die('unhandled', { message: String(e.message || e).slice(0, 200), code: e.code });
  });
} else {
  module.exports = {
    capsBlockNewPreparation,
    findResumableReplacementEnvelope,
    summarizeProgramPreparationEligibility,
    SUPERSEDE_ENVELOPE_ID,
    PROGRAM_ID,
    TENANT_ID,
  };
}
