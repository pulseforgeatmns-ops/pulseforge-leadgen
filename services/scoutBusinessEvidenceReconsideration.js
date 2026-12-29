'use strict';

const { EVIDENCE_BLOCKED_RECONSIDER_REASONS, MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS } = require('./scoutCandidateEvidenceLifecycle');

const RECONSIDER_DEFER_REASON = 'business_evidence_reconsider';
const SCOPE_SQL = 'tenant_id=$1 AND search_fingerprint=$2 AND plan_version=$3 AND ticket_version=$4';

// Tenant 10 attempted tickets remain permanently outside claimDue. Revisit
// only the authenticated crawl in place. This path has no discovery, queue,
// qualification, fetch or provider callbacks. A review and its ticket commit
// together or both roll back.
async function reconsiderLocal(pool, scope, sequence, before, context) {
  const result = {scheduled:0, reconsidered:0, escalated:0};
  const [tenantId,fingerprint,plan,version] = scope;
  const tickets = require('./scoutCandidateTickets');
  const lifecycle = require('./scoutCandidateEvidenceLifecycle');
  const {createBusinessEvidenceCursorStore} = require('./scoutBusinessEvidenceCursor');
  const protection = require('./scoutDiscoveryProtection');
  const {hostKey} = require('./scoutHostIdentity');
  const {evaluateReplenishmentAdmission} = require('../utils/replenishmentVertical');
  const {admissionContext,dependencyKey} = context || {};
  if (admissionContext?.tenantId !== tenantId || !dependencyKey ||
      plan !== require('./scoutQueryCheckpoints').PLAN_VERSION || version !== tickets.TICKET_VERSION) return result;

  const cursor = createBusinessEvidenceCursorStore({pool,tenantId,fingerprint});
  return require('./scoutBoundedAcquisitionBudget').transaction(pool,async db=>{
    await protection.lock(db);
    const receipt = await cursor.currentReceipt(db);
    if (receipt?.sequence !== sequence) return result;
    const {rows} = await db.query(`SELECT w.* FROM scout_candidate_work w
      WHERE ${SCOPE_SQL} AND w.dependency_key=$5 AND w.attempts=1
        AND w.claim_token IS NULL AND w.lease_until IS NULL
        AND w.last_completion_revision=w.membership_revision AND w.last_completion_token IS NOT NULL
        AND ((w.state='blocked' AND w.reason=ANY($6::text[])) OR (w.state='deferred' AND w.reason=$7))
        AND ($8::timestamptz IS NULL OR w.updated_at<$8::timestamptz)
        AND w.outcome_evidence->'durableCrawl'->>'quote' IS NOT NULL
        AND NOT (${protection.retiredPlace(tenantId,true)})
      ORDER BY w.candidate_key FOR UPDATE SKIP LOCKED`,
    [...scope,dependencyKey,EVIDENCE_BLOCKED_RECONSIDER_REASONS,RECONSIDER_DEFER_REASON,before]);
    if (!rows.length) return result;
    const locked = new Set();
    for (const row of rows) {
      const {rows:[guard]} = await db.query('SELECT pg_try_advisory_xact_lock(261024,hashtext($1)) AS held',[row.candidate_key]);
      if (guard.held) locked.add(row.candidate_key);
    }
    const holds = await protection.ticketExclusionReasons(db,tenantId,locked);
    for (const row of rows) {
      const key = row.candidate_key;
      if (!locked.has(key) || holds.has(key)) continue;
      const saved = row.outcome_evidence;
      const prior = saved.reconsiderEligibleAtSequence ?? 0;
      if (!Number.isSafeInteger(prior) || prior<0 || prior>=sequence || saved.autonomousExhausted) continue;

      // An earlier deployment may have deferred a blocked ticket. Strip
      // only the two scheduling fields and prove the original outcome hash.
      const {reconsiderEligibleAtSequence,reconsiderScheduledAt,...withoutSchedule} = saved;
      const original = saved.initialOutcome || withoutSchedule;
      const reason = EVIDENCE_BLOCKED_RECONSIDER_REASONS.find(r=>
        tickets.confirmsBlockedOutcome(row,r,original));
      if (!reason || (row.state==='blocked' && row.reason!==reason) || original.autonomousExhausted
          || original.version!==lifecycle.LIFECYCLE_VERSION || original.admissionReason!=='unclassifiable_vertical') continue;
      const crawl = original.durableCrawl;
      const count = saved.autonomousReconsiderCount;
      const initialCount = original.autonomousReconsiderCount;
      if (!Number.isSafeInteger(initialCount) || initialCount<1 || !Number.isSafeInteger(count)
          || count<initialCount || count>=MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS
          || (saved.initialOutcome && (!saved.reused || count!==initialCount+1 || !prior))
          || !['no_evidence','evidence'].includes(original.evidenceOutcome)
          || typeof crawl?.quote!=='string' || !crawl.quote.trim()
          || tickets.canonicalJson(saved.durableCrawl)!==tickets.canonicalJson(crawl)) continue;
      const members = (await db.query(`SELECT raw_candidate FROM scout_candidate_memberships
        WHERE ${SCOPE_SQL} AND candidate_key=$5 ORDER BY member_key`,[...scope,key])).rows;
      if (!members.length || members.length!==Number(row.membership_revision)
          || members.some(m=>tickets.candidateKey(m.raw_candidate)!==key)) continue;
      const raw = members[0].raw_candidate;
      // Use the dispatcher's full set of observations and conflict checks.
      const [business] = require('./scoutCandidateTicketDispatch').claimedCompanies([{
        candidateKey:key,reason,members:members.map(m=>m.raw_candidate),
      }],tenantId);
      if (!business?.name || (crawl.source_url &&
          hostKey(crawl.source_url)!==hostKey(business.website || business.domain))) continue;
      const company = lifecycle.applyReusableCrawlToCandidate({...business,placeId:raw.placeId || raw.place_id,
        _scoutWorkMeta:{candidateKey:key,reason},_operatorReviewFingerprint:fingerprint},crawl);
      const admission = evaluateReplenishmentAdmission(company,admissionContext);
      // Neither affirmative fit nor affirmative exclusions permit new
      // intake through the local reconsideration path.
      if (admission.admitted || admission.reason!=='unclassifiable_vertical'
          || !lifecycle.isPlausibleMissionCandidate(company,admissionContext)) continue;
      const previous = {...original,initialOutcome:original,autonomousReconsiderCount:count,
        reconsiderEligibleAtSequence:sequence,reused:true};
      const step = lifecycle.classifyInsufficientEvidenceOutcome({company,admissionContext,admission,
        priorEvidence:previous,reconsiderCount:count,
        evidenceOutcome:{outcome:original.evidenceOutcome,reason:'reused_durable_crawl',durableCrawl:crawl}});
      let evidence,state='blocked',nextReason=reason;
      if (step.disposition==='operator_review_required') {
        evidence = step.operatorPackage;
        if (evidence.candidateKey!==key) throw Error('evidence_review_identity_mismatch');
        const action = await lifecycle.persistOperatorReviewAction(db,tenantId,evidence);
        evidence = {...evidence,actionId:action.actionId};
        state='operator_review';
        nextReason='operator_review_required';
        result.escalated++;
      } else if (step.disposition==='research_reconsider') {
        evidence = {...previous,...step.finish.evidence};
      } else continue;
      const update = await db.query(`UPDATE scout_candidate_work SET state=$6, reason=$7, next_attempt_at=NULL,
        outcome_evidence=$8::jsonb,updated_at=clock_timestamp() WHERE ${SCOPE_SQL} AND candidate_key=$5
        AND last_completion_token=$9 AND membership_revision=$10 AND claim_token IS NULL
        RETURNING state=$6 AND reason=$7 AND outcome_evidence=$8::jsonb AS confirmed`,
      [...scope,key,state,nextReason,evidence,row.last_completion_token,row.membership_revision]);
      if (update.rowCount!==1 || !update.rows[0].confirmed) throw Error('evidence_review_unconfirmed');
      result.reconsidered++;
    }
    return result;
  });
}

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
  reconsideration = null,
} = {}) {
  if (!db?.query || cursorSequence == null || !Number.isSafeInteger(cursorSequence) || cursorSequence < 1) {
    return { scheduled: 0, skipped: true };
  }
  const scope = [String(tenantId), String(fingerprint), planVersion, ticketVersion];
  if (scope[0]==='10') return reconsiderLocal(db,scope,cursorSequence,scheduleNotBefore,reconsideration);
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