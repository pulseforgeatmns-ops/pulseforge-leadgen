'use strict';

// Explicit, audited retirement of the tenant-10 email-recovery maintenance posture.
//
// The recovery latch (anchor_email_recovery_control: maintenance_armed=true, undeletable) is NEVER modified, cleared or
// deleted here. Retirement is a separate, immutable, hash-bound record that readState() honors only when the control row
// is still armed with no manifest. Once retired:
//   - tenant 10 reports mode 'legacy' with retired=true (governed preparation, enrichment and dispatch are available);
//   - every historical quarantine remains enforced (identity, company and alias holds, dispatch-time checks, expiry
//     protection) and any unquarantined attempted/uncertain row blocks work exactly as it did under the latch;
//   - ANCHOR_EMAIL_RECOVERY_MAINTENANCE (the environment kill switch) still outranks retirement and re-closes tenant 10;
//   - an installed manifest or scoped resume (control.manifest != null) still takes precedence over retirement.
// Retirement is refused while any attempted/uncertain row lacks its exact quarantine decision. There is no un-retire
// operation; re-closing is the kill switch or a forward fix. No startup DDL: apply is an explicit operator step.
const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { listUnresolved, classifyBlockingRows } = require('./anchorEmailQuarantine');

const RECOVERY_LOCK_KEY = 'anchor-email-recovery:10';
const TABLE = 'anchor_email_recovery_retirements';
const EVIDENCE_VERSION = 1;

const DDL = [
  `CREATE TABLE IF NOT EXISTS ${TABLE} (
    id text PRIMARY KEY,
    tenant_id text NOT NULL UNIQUE CHECK (tenant_id='10'),
    approval_ref text NOT NULL CHECK (btrim(approval_ref)<>''),
    operator_id text NOT NULL CHECK (btrim(operator_id)<>''),
    decision_hash text NOT NULL UNIQUE CHECK (decision_hash ~ '^[a-f0-9]{64}$'),
    evidence jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (id='retirement_'||decision_hash)
  )`,
  `DO $$ BEGIN
    IF NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgname='anchor_retirement_permanent' AND tgrelid='${TABLE}'::regclass) THEN
      CREATE TRIGGER anchor_retirement_permanent BEFORE UPDATE OR DELETE OR TRUNCATE ON ${TABLE}
        FOR EACH STATEMENT EXECUTE FUNCTION anchor_recovery_immutable();
    END IF;
  END $$`,
];

function fail(code, reason) {
  throw Object.assign(new Error(reason || code), { code, reason: reason || code, status: 409, providerBoundaryCrossed: false });
}
function text(value, max = 512) {
  return typeof value === 'string' && value.length > 0 && value.length <= max && value === value.trim() && !/[\u0000-\u001f\u007f]/.test(value);
}

// The record is trusted only if its id, hash and evidence agree and the evidence itself proves a clean closure.
function verifiedEvidence(row) {
  if (!row || row.tenant_id !== '10' || !text(row.approval_ref) || !text(row.operator_id)) return null;
  const e = row.evidence;
  if (!e || typeof e !== 'object' || e.version !== EVIDENCE_VERSION || e.tenantId !== '10') return null;
  if (e.approvalRef !== row.approval_ref || e.operatorId !== row.operator_id) return null;
  if (e.controlArmed !== true || e.controlManifestNull !== true || e.unresolvedBlocking !== 0) return null;
  if (hash(e) !== row.decision_hash || row.id !== `retirement_${row.decision_hash}`) return null;
  return e;
}

/** Used by readState(). Returns the verified evidence, null when no retirement exists; throws (fail closed) if one is corrupt. */
async function readRetirement(db, { lockControl = false } = {}) {
  const table = await db.query('SELECT to_regclass($1) AS t', [`public.${TABLE}`]);
  if (!table.rows?.[0]?.t) return null;
  const { rows } = await db.query(`SELECT * FROM ${TABLE} WHERE tenant_id='10'${lockControl ? ' FOR SHARE' : ''}`);
  if (!rows.length) return null;
  const evidence = rows.length === 1 ? verifiedEvidence(rows[0]) : null;
  if (!evidence) fail('anchor_recovery_invalid_manifest', 'recovery_retirement_invalid');
  return Object.freeze({ id: rows[0].id, decisionHash: rows[0].decision_hash, approvalRef: rows[0].approval_ref, operatorId: rows[0].operator_id });
}

async function exists(db, relation) {
  return Boolean((await db.query('SELECT to_regclass($1) AS t', [`public.${relation}`])).rows[0].t);
}

/** Read-only. Everything that decides the retirement is in `evidence`; the plan hash binds evidence and blockers. */
async function planRetirement(db, { lock = false } = {}) {
  const blockers = [];
  if (!(await exists(db, 'anchor_email_recovery_control'))) {
    const evidence = { version: EVIDENCE_VERSION, tenantId: '10', controlArmed: false, controlManifestNull: false };
    return { kind: 'anchor_email_recovery_retirement_plan', evidence, blockers: ['recovery_control_absent'], blockingItemIds: [],
      planHash: hash({ evidence, blockers: ['recovery_control_absent'] }) };
  }
  const control = (await db.query(`SELECT singleton, maintenance_armed, manifest FROM anchor_email_recovery_control${lock ? ' FOR UPDATE' : ''}`)).rows;
  const controlArmed = control.length === 1 && control[0].singleton === true && control[0].maintenance_armed === true;
  const controlManifestNull = controlArmed && control[0].manifest === null;
  if (!controlArmed) blockers.push('recovery_control_invalid');
  else if (!controlManifestNull) blockers.push('recovery_manifest_installed');

  const [reservationsOk, quarantinesOk, immutableFn] = await Promise.all([
    exists(db, 'anchor_email_recovery_reservations'), exists(db, 'anchor_email_quarantines'),
    db.query("SELECT 1 FROM pg_proc WHERE proname='anchor_recovery_immutable'").then(r => r.rows.length > 0),
  ]);
  if (!reservationsOk || !quarantinesOk || !immutableFn) blockers.push('recovery_schema_incomplete');
  if (await exists(db, TABLE) && (await db.query(`SELECT 1 FROM ${TABLE} WHERE tenant_id='10'`)).rows.length) blockers.push('retirement_already_recorded');

  let reservations = null, dispatchedReservations = null, quarantineHashes = [], unresolved = { rawCount: 0, quarantinedCount: 0, blockingCount: 0, ids: [], blockingIds: [] };
  if (reservationsOk && quarantinesOk) {
    const r = (await db.query('SELECT count(*)::int AS n, count(dispatch_started_at)::int AS d FROM anchor_email_recovery_reservations')).rows[0];
    reservations = r.n; dispatchedReservations = r.d;
    const quarantines = (await db.query("SELECT * FROM anchor_email_quarantines WHERE tenant_id='10' ORDER BY decision_hash")).rows;
    quarantineHashes = quarantines.map(q => q.decision_hash);
    const rows = await listUnresolved(db, '10');
    const classified = classifyBlockingRows(rows, quarantines);
    unresolved = { rawCount: classified.rawCount, quarantinedCount: classified.quarantinedCount, blockingCount: classified.blockingCount,
      ids: rows.map(x => x.item_id).sort(), blockingIds: classified.blockingRows.map(x => x.item_id).sort() };
    if (classified.blockingCount > 0) blockers.push('unresolved_attempts_not_quarantined');
  }
  const evidence = {
    version: EVIDENCE_VERSION, tenantId: '10', controlArmed, controlManifestNull,
    reservations, dispatchedReservations, quarantines: quarantineHashes.length, quarantineSetHash: hash(quarantineHashes),
    unresolvedRaw: unresolved.rawCount, unresolvedQuarantined: unresolved.quarantinedCount, unresolvedBlocking: unresolved.blockingCount,
    unresolvedItemIds: unresolved.ids,
  };
  return { kind: 'anchor_email_recovery_retirement_plan', evidence, blockers, blockingItemIds: unresolved.blockingIds,
    planHash: hash({ evidence, blockers }) };
}

/**
 * One transaction under the recovery advisory lock with the control row locked. Recomputes the plan inside the lock and
 * refuses on any drift from `confirm`. Creates the immutable table (additive, tenant-10 only) and inserts the record.
 */
async function applyRetirement(pool, { operatorId, operatorRole, approvalRef, confirm } = {}) {
  if (!text(String(operatorId ?? '')) || !['admin', 'manager'].includes(operatorRole)) fail('retirement_operator_required');
  if (!text(approvalRef)) fail('retirement_approval_ref_required');
  if (typeof confirm !== 'string' || !/^[a-f0-9]{64}$/.test(confirm)) fail('retirement_confirm_required');
  const db = await pool.connect();
  try {
    await db.query('BEGIN');
    await db.query("SET LOCAL lock_timeout='5s'");
    await db.query("SET LOCAL statement_timeout='30s'");
    await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [RECOVERY_LOCK_KEY]);
    const plan = await planRetirement(db, { lock: true });
    if (plan.planHash !== confirm) fail('retirement_plan_changed');
    if (plan.blockers.length) fail('retirement_blocked', plan.blockers.join(','));
    for (const ddl of DDL) await db.query(ddl);
    const evidence = { ...plan.evidence, approvalRef, operatorId: String(operatorId), operatorRole };
    const decisionHash = hash(evidence);
    const { rows } = await db.query(
      `INSERT INTO ${TABLE}(id,tenant_id,approval_ref,operator_id,decision_hash,evidence) VALUES($1,'10',$2,$3,$4,$5::jsonb) RETURNING id,decision_hash,created_at`,
      [`retirement_${decisionHash}`, approvalRef, String(operatorId), decisionHash, JSON.stringify(evidence)]);
    await db.query('COMMIT');
    return { applied: true, id: rows[0].id, decisionHash: rows[0].decision_hash, evidence };
  } catch (error) {
    try { await db.query('ROLLBACK'); } catch (_) { /* connection already aborted */ }
    throw error;
  } finally { db.release(); }
}

module.exports = { planRetirement, applyRetirement, readRetirement, verifiedEvidence, TABLE, DDL, RECOVERY_LOCK_KEY };
