'use strict';

const { EVIDENCE_BLOCKED_RECONSIDER_REASONS, MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS } = require('./scoutCandidateEvidenceLifecycle');

const RECONSIDER_DEFER_REASON = 'business_evidence_reconsider';
const SCOPE_SQL = 'tenant_id=$1 AND search_fingerprint=$2 AND plan_version=$3 AND ticket_version=$4';

/**
 * After the evidence cursor advances, eligible blocked evidence tickets become due
 * for one bounded reconsider pass (idempotent per cursor sequence).
 */
async function scheduleEvidenceReconsiderationAfterCursorAdvance(db, {
  tenantId,
  fingerprint,
  planVersion,
  ticketVersion,
  cursorSequence,
  scheduleNotBefore = null,
} = {}) {
  if (!db?.query || cursorSequence == null || !Number.isSafeInteger(cursorSequence) || cursorSequence < 1) {
    return { scheduled: 0, skipped: true };
  }
  const scope = [String(tenantId), String(fingerprint), planVersion, ticketVersion];
  const reasons = EVIDENCE_BLOCKED_RECONSIDER_REASONS;
  const { rowCount } = await db.query(`
    UPDATE scout_candidate_work w
    SET state = 'deferred',
        reason = $7,
        next_attempt_at = clock_timestamp(),
        outcome_evidence = COALESCE(outcome_evidence, '{}'::jsonb) || jsonb_build_object(
          'reconsiderEligibleAtSequence', $8::bigint,
          'reconsiderScheduledAt', to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
        ),
        updated_at = clock_timestamp()
    WHERE ${SCOPE_SQL}
      AND w.state = 'blocked'
      AND w.reason = ANY($5::text[])
      AND COALESCE((w.outcome_evidence->>'autonomousReconsiderCount')::int, 0) < $6::int
      AND (
        w.outcome_evidence->>'reconsiderEligibleAtSequence' IS NULL
        OR (w.outcome_evidence->>'reconsiderEligibleAtSequence')::bigint < $8::bigint
      )
      AND ($9::timestamptz IS NULL OR w.updated_at < $9::timestamptz)
  `, [...scope, reasons, MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS, RECONSIDER_DEFER_REASON, cursorSequence, scheduleNotBefore]);
  return { scheduled: rowCount, cursorSequence };
}

module.exports = {
  RECONSIDER_DEFER_REASON,
  scheduleEvidenceReconsiderationAfterCursorAdvance,
};