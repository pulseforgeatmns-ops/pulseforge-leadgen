'use strict';

// Step-up confirmation for sensitive approvals (Scout research spending).
// A remembered or long-lived session is never enough on its own: the signed-in
// admin re-enters their password, which records a short-lived, single-use,
// purpose-bound marker inside the existing server-side session row. The
// session ID is unchanged, so grants pinned to the approver's session hash
// still bind. The marker is consumed atomically in SQL, so it cannot be
// replayed by a concurrent request and consuming it never re-saves (or
// resurrects) a session that was logged out in another tab.
const SCOUT_PLAN_PURPOSES = ['anchor_continuous_v1','anchor_pair_resume_v11','anchor_ready_transfer_v10','anchor_ready_pair_v1','anchor_directory_review_v9','anchor_verified_admit_v1','anchor_search_evidence_v1','anchor_role_replay_v8','anchor_transfer_30_v1','anchor_emmett_v3_30d','anchor_inventory_monid_v1', 'scout_queue_intake', 'scout_queue_admission', 'scout_autonomous_approve',
  'scout_autonomous_successor_approve', 'scout_bedford_replace', 'scout_autonomous_revoke'];
const PURPOSES = Object.freeze([...SCOUT_PLAN_PURPOSES, 'scout_research_approval', 'scout_research_cycle_release',
  'scout_historical_facility_recovery', 'mission_authorization_amendment']);
const VALID_MS = 2 * 60 * 1000;
const MAX_FAILURES = 5;
const LOCKOUT_MS = 15 * 60 * 1000;

const failures = new Map();

function lockedUntil(userId, now = Date.now()) {
  const entry = failures.get(String(userId));
  return entry && entry.count >= MAX_FAILURES && now < entry.until ? entry.until : 0;
}
function recordFailure(userId, now = Date.now()) {
  const key = String(userId), entry = failures.get(key);
  const next = entry && now < entry.until ? { count: entry.count + 1, until: entry.until } : { count: 1, until: now + LOCKOUT_MS };
  if (next.count >= MAX_FAILURES) next.until = now + LOCKOUT_MS;
  failures.set(key, next);
  if (failures.size > 5000) failures.clear();
}
function clearFailures(userId) { failures.delete(String(userId)); }

function marker(userId, purpose, now = Date.now()) {
  return { userId: String(userId), purpose, at: now, expiresAt: now + VALID_MS };
}

// Returns true only if this exact session held an unexpired marker for this
// user and purpose; the marker is removed in the same statement.
function isScoutPlanBound(purpose) {
  return SCOUT_PLAN_PURPOSES.includes(purpose);
}

async function consume(db, { sessionId, userId, purpose, planHash, now = Date.now() }) {
  if (typeof sessionId !== 'string' || !sessionId || !PURPOSES.includes(purpose) || !userId) return false;
  const bound = isScoutPlanBound(purpose);
  if (bound && (typeof planHash !== 'string' || !/^[a-f0-9]{64}$/.test(planHash))) return false;
  const params = [sessionId, String(userId), purpose, now];
  if (bound) params.push(planHash);
  const { rows } = await db.query(`UPDATE "session" SET sess = (sess::jsonb - 'freshConfirmation')::json
    WHERE sid = $1 AND expire > clock_timestamp()
      AND sess::jsonb #>> '{freshConfirmation,userId}' = $2
      AND sess::jsonb #>> '{freshConfirmation,purpose}' = $3
      AND (sess::jsonb #>> '{freshConfirmation,expiresAt}')::bigint > $4
      ${bound ? "AND sess::jsonb #>> '{freshConfirmation,planHash}' = $5" : ''}
    RETURNING sid`, params);
  return rows.length === 1;
}

module.exports = { PURPOSES, isScoutPlanBound, VALID_MS, MAX_FAILURES, LOCKOUT_MS, lockedUntil, recordFailure, clearFailures, marker, consume };
