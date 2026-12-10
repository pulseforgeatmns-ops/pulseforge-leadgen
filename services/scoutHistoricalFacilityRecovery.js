'use strict';
// SPEC-SCOUT-FACILITY-004A. A single historical, operator-approved set. This
// module has no search, provider, cycle-claim, enrichment or outbound entry.
const { hash } = require('./scoutBoundedAcquisitionBudget');
const { createCandidateTicketStore } = require('./scoutCandidateTickets');
const { claimedCompanies } = require('./scoutCandidateTicketDispatch');
const { GovernedOutboundStore } = require('./governedOutboundStore');
const { sessionBindingHash, assertPreparationApprover } = require('./anchorCrmPreparationIdentity');
const research = require('./scoutResearchMission');
const max = require('./maxOutboundControlLoop');

const TENANT = '10';
const ROOT = '94904f8c-1dec-4224-967e-1f9a004c626a';
const OBJECTIVE = 'ab58c450-3faf-584b-8e6f-140aceecc6ec';
const SOURCE_CYCLE = 'obj:94904f8c-1dec-4224-967e-1f9a004c626a:4';
const SOURCE_GRANT = '1f0cf65b6b1d6de1cb5cc85cd5eb331272b12a5536a79b1a2b69cedcf21f2190';
const CLASSIFIER = 'anchor-facility-research-v3';
const PLACE_IDS = Object.freeze([
  'ChIJH0_J1mK044kRYqWNDrbyOvc', 'ChIJDX6nP2O044kRzugnBVGIBos',
  'ChIJyyzx2qKx44kRpPTvuP35ljs', 'ChIJP6_Fjgu144kR2z62y1mqCGE',
  'ChIJSXwOe3K244kRUJvM5OfWZ5I', 'ChIJk1IOU0e144kRcA3C33Ciz9M',
  'ChIJYVMjSZC044kRQTIG6wIPBAI', 'ChIJAx0Gv1VL4okRhanvQqAzC3I',
]);
const REF = /^[a-zA-Z0-9_.:-]{1,120}$/;
const fail = code => { throw Object.assign(Error(code), { code, retryAllowed: false }); };

async function transaction(pool, fn, readOnly = false) {
  const db = await pool.connect(); let committing = false, discard = false;
  try {
    await db.query(readOnly ? 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY' : 'BEGIN');
    await db.query("SET LOCAL lock_timeout='2s'");
    await db.query("SET LOCAL statement_timeout='30s'");
    const value = await fn(db);
    committing = true; await db.query('COMMIT'); committing = false;
    return value;
  } catch (error) {
    try { await db.query('ROLLBACK'); } catch { discard = true; }
    if (committing) fail('facility_recovery_commit_uncertain');
    throw error;
  } finally { db.release(discard || committing); }
}

async function assertOperator(db, actor, lock = false) {
  if (!actor || actor.role !== 'admin' || !/^[1-9][0-9]{0,18}$/.test(String(actor.id))) fail('facility_recovery_operator_invalid');
  const user = (await db.query('SELECT client_id FROM users WHERE id::text=$1', [String(actor.id)])).rows[0];
  if (!user) fail('facility_recovery_operator_invalid');
  await assertPreparationApprover(db, { operatorId: String(actor.id), operatorRole: 'admin',
    preparationAuthority: { approverSessionHash: sessionBindingHash(actor.sessionId),
      approverAccountClientId: user.client_id == null ? null : Number(user.client_id) } },
  { sessionId: actor.sessionId, lock });
}

async function snapshot(db, authorizationRef, actor, lock = false) {
  if (!REF.test(authorizationRef || '')) fail('facility_recovery_reference_invalid');
  if (process.env.SCOUT_ANCHOR_FACILITY_RECOVERY_ENABLED !== 'true') fail('facility_recovery_classifier_disabled');
  await assertOperator(db, actor, lock);
  const cycle = (await db.query(`SELECT c.cycle_id,c.cycle_number,c.state,c.claimed_at,c.finished_at,c.result,
    g.research_mission_id,g.manifest->>'researchMissionHash' AS research_mission_hash,g.program_id,g.manifest
    FROM scout_research_only_cycles c JOIN scout_research_only_grants g ON g.grant_id=c.grant_id
    WHERE c.tenant_id=$1 AND c.grant_id=$2 AND c.cycle_number=1 AND c.cycle_id=$3`,
  [TENANT, SOURCE_GRANT, SOURCE_CYCLE])).rows[0];
  if (!cycle || cycle.state !== 'completed' || Number(cycle.result?.retainedCandidates) !== 0)
    fail('facility_recovery_source_cycle_mismatch');
  if (!cycle.result?.providerReceipt?.providers?.some(p => p.provider === 'google_places'
    && p.status === 'completed' && p.queries?.some(q => q.httpStatus === 200)))
    fail('facility_recovery_source_provenance_missing');
  if (cycle.manifest?.tenantId !== TENANT || cycle.manifest?.researchMissionId !== cycle.research_mission_id
    || cycle.manifest?.permissions?.discovery !== true || cycle.manifest?.permissions?.enrichment !== false
    || cycle.manifest?.permissions?.outbound !== false
    || !['scout-research-authorization-v1'].includes(cycle.manifest?.authorizationPolicyVersion))
    fail('facility_recovery_source_authority_mismatch');
  const root = (await db.query(`SELECT id FROM max_durable_execution_tasks
    WHERE tenant_id=$1 AND id=$2::uuid AND objective_id=$3::uuid AND specialist='max_objective'`,
  [TENANT, ROOT, OBJECTIVE])).rows[0];
  if (!root) fail('facility_recovery_root_mismatch');
  const program = (await db.query(`SELECT * FROM acquisition_outbound_programs WHERE tenant_id=$1 AND id=$2 AND mode<>'revoked'`,
    [TENANT, cycle.program_id])).rows[0];
  if (!program) fail('facility_recovery_program_changed');
  const mission = await research.loadResearchMission(db, { id: cycle.research_mission_id,
    missionHash: cycle.research_mission_hash, program, lock });
  const source = research.researchSource(mission);
  const scope = max.sourceScope(source);
  if (!scope.eligibleSubsegments.includes('managed_facilities')) fail('facility_recovery_mission_scope_changed');
  const owner = (await db.query(`SELECT query_key,search_fingerprint FROM scout_tenant_query_owners
    WHERE tenant_id=$1 AND lower(query_text)='dental office merrimack nh'
      AND claimed_at>= $2 AND claimed_at<= $3`, [TENANT, cycle.claimed_at, cycle.finished_at])).rows;
  if (owner.length !== 1) fail('facility_recovery_source_query_mismatch');
  const rows = (await db.query(`SELECT w.*,m.raw_candidate,m.query_key,m.payload_hash,m.ordinal
    FROM scout_candidate_memberships m JOIN scout_candidate_work w
      ON (w.tenant_id,w.search_fingerprint,w.plan_version,w.ticket_version,w.candidate_key)=
         (m.tenant_id,m.search_fingerprint,m.plan_version,m.ticket_version,m.candidate_key)
    WHERE m.tenant_id=$1 AND m.query_key=$2 AND m.search_fingerprint=$3
      AND m.raw_candidate->>'placeId'=ANY($4::text[])
    ORDER BY m.raw_candidate->>'placeId'${lock ? ' FOR UPDATE OF w' : ''}`,
  [TENANT, owner[0].query_key, owner[0].search_fingerprint, PLACE_IDS])).rows;
  if (rows.length !== 8 || new Set(rows.map(x => x.candidate_key)).size !== 8
    || new Set(rows.map(x => x.raw_candidate.placeId)).size !== 8
    || PLACE_IDS.some(id => !rows.some(row => row.raw_candidate.placeId === id)))
    fail('facility_recovery_ticket_set_mismatch');
  const { evaluateFacilityResearch } = require('../utils/anchorFacilityResearch');
  const allowedCities = max.resolveScoutRampAllowedCities(scope);
  const items = rows.map(row => {
    const prior = row.outcome_evidence || {};
    if (row.state !== 'blocked' || row.reason !== 'business_evidence_not_authorized' || Number(row.attempts) !== 1
      || prior.admissionReason !== 'unclassifiable_vertical'
      || prior.facilityDecision?.recognition?.reason !== 'facility_category_evidence_missing'
      || prior.facilityDecision?.version !== 'anchor-facility-research-v2'
      || row.claim_token != null) fail('facility_recovery_prior_decision_changed');
    const decision = evaluateFacilityResearch(row.raw_candidate,
      { missionSegments: scope.eligibleSubsegments, missionCities: allowedCities });
    const facility = decision.facilityDecision;
    if (facility.version !== CLASSIFIER || facility.recognition?.category !== 'medical_office'
      || facility.geography?.status !== 'eligible' || facility.suitability?.status !== 'suitable')
      fail('facility_recovery_evidence_not_eligible');
    return { candidateKey: row.candidate_key, searchFingerprint: row.search_fingerprint,
      planVersion: row.plan_version, ticketVersion: row.ticket_version, placeId: row.raw_candidate.placeId,
      name: row.raw_candidate.companyName, membershipRevision: String(row.membership_revision),
      payloadHash: row.payload_hash, evidenceHash: hash(row.raw_candidate), priorHash: hash(prior),
      originalState: row.state, originalReason: row.reason, originalAttempts: String(row.attempts),
      classification: { recognition: facility.recognition.status, category: facility.recognition.category,
        geography: facility.geography.status, suitability: facility.suitability.status } };
  });
  if (new Set(items.map(x => x.searchFingerprint)).size !== 1
    || new Set(items.map(x => x.planVersion)).size !== 1
    || new Set(items.map(x => x.ticketVersion)).size !== 1) fail('facility_recovery_ticket_scope_mismatch');
  const manifest = { version: 1, kind: 'scout_historical_facility_recovery', tenantId: TENANT,
    rootTaskId: ROOT, objectiveId: OBJECTIVE, sourceCycleId: SOURCE_CYCLE, sourceGrantId: SOURCE_GRANT, sourceGrantCycle: 1,
    researchMissionId: mission.id, researchMissionHash: mission.mission_hash, programId: program.id,
    classifierVersion: CLASSIFIER, authorizationRef, operatorId: String(actor.id), items };
  return { manifest, manifestHash: hash(manifest), scope, program, source, rows };
}

async function preview(pool, input, actor) {
  if (!input || Object.keys(input).sort().join() !== 'authorizationRef') fail('facility_recovery_preview_invalid');
  return transaction(pool, async db => {
    await assertOperator(db, actor);
    const existing = (await db.query(`SELECT id,manifest,manifest_hash,operator_id
      FROM scout_historical_facility_recoveries WHERE authorization_ref=$1 AND tenant_id=$2`,
    [input.authorizationRef,TENANT])).rows[0];
    if (existing) {
      if (existing.operator_id !== String(actor.id)) fail('facility_recovery_operator_mismatch');
      return { manifest: existing.manifest, manifestHash: existing.manifest_hash,
        status: 'already_authorized', previewOnly: true, providerCalls: 0, cycleClaims: 0 };
    }
    const plan = await snapshot(db, input.authorizationRef, actor);
    return { manifest: plan.manifest, manifestHash: plan.manifestHash, status: 'previewed',
      previewOnly: true, providerCalls: 0, cycleClaims: 0 };
  }, true);
}

async function inspect(pool, recoveryId) {
  if (!/^[a-f0-9]{64}$/.test(recoveryId || '')) fail('facility_recovery_id_invalid');
  const run = (await pool.query(`SELECT id,tenant_id,root_task_id,source_grant_id,source_cycle_number,
    research_mission_id,authorization_ref,operator_id,classifier_version,created_at
    FROM scout_historical_facility_recoveries WHERE id=$1 AND tenant_id=$2`, [recoveryId,TENANT])).rows[0];
  if (!run) fail('facility_recovery_not_found');
  const rows = (await pool.query(`SELECT i.id,i.candidate_key,i.place_id,i.original_state,i.original_reason,i.original_outcome,
    i.attempt_token,i.attempted_at,i.classifier_version,i.state,i.final_state,i.final_reason,i.final_evidence,
    i.candidate_id,i.finished_at,c.company,c.domain,c.vertical,c.location,c.recovery_item_id
    FROM scout_historical_facility_recoveries r JOIN scout_historical_facility_recovery_items i ON i.recovery_id=r.id
    LEFT JOIN scout_research_candidates c ON c.id=i.candidate_id
    WHERE r.id=$1 AND r.tenant_id=$2 ORDER BY i.place_id`, [recoveryId, TENANT])).rows;
  return { recovery: run, items: rows, finished: rows.length === 8 && rows.every(x => x.state === 'finished'),
    durableRetained: rows.filter(x => x.candidate_id != null && x.recovery_item_id === x.id).length };
}

// Called within scoutCandidateTickets.finish's transaction, after its fenced
// work-row lock and before the candidate insert. A caller-supplied sink cannot
// turn a cycle into a recovery or select another ticket.
async function assertRecoveryWrite(db, sink) {
  const row = (await db.query(`SELECT i.id FROM scout_historical_facility_recovery_items i
    JOIN scout_candidate_work w ON (w.tenant_id,w.search_fingerprint,w.plan_version,w.ticket_version,w.candidate_key)=
      (i.tenant_id,i.search_fingerprint,i.plan_version,i.ticket_version,i.candidate_key)
    WHERE i.id=$1 AND i.tenant_id=$2 AND i.research_mission_id=$3 AND i.candidate_key=$4
      AND i.attempt_token=$5::uuid AND i.state='claimed' AND w.claim_token=i.attempt_token
      AND w.lease_until>clock_timestamp() FOR SHARE OF i`,
  [sink.recoveryItemId, TENANT, sink.researchMissionId, sink.candidateKey, sink.claimToken])).rows[0];
  if (!row) fail('facility_recovery_write_fenced');
}

async function execute(pool, input, actor) {
  if (!input || Object.keys(input).sort().join() !== 'manifest,manifestHash'
    || hash(input.manifest) !== input.manifestHash) fail('facility_recovery_exact_approval_required');
  const recoveryId = input.manifestHash;
  const existing = (await pool.query('SELECT id,manifest_hash FROM scout_historical_facility_recoveries WHERE id=$1',
    [recoveryId])).rows[0];
  if (existing) {
    await transaction(pool, db => assertOperator(db, actor), true);
    if (String(actor.id) !== String(input.manifest.operatorId)) fail('facility_recovery_operator_mismatch');
    return { ...(await inspect(pool, recoveryId)), idempotent: true };
  }
  const claimed = await transaction(pool, async db => {
    const plan = await snapshot(db, input.manifest.authorizationRef, actor, true);
    if (plan.manifestHash !== input.manifestHash || JSON.stringify(plan.manifest) !== JSON.stringify(input.manifest))
      fail('facility_recovery_preview_stale');
    const confirmed = await require('../utils/freshConfirmation').consume(db,
      { sessionId: actor.sessionId, userId: actor.id, purpose: 'scout_historical_facility_recovery' });
    if (!confirmed) fail('fresh_confirmation_required');
    const keys = plan.manifest.items.map(x => x.candidateKey);
    const row = plan.rows[0];
    const ticketStore = createCandidateTicketStore({ pool, tenantId: TENANT, fingerprint: row.search_fingerprint,
      planVersion: row.plan_version, ticketVersion: row.ticket_version });
    await db.query(`INSERT INTO scout_historical_facility_recoveries
      (id,tenant_id,root_task_id,source_grant_id,source_cycle_number,research_mission_id,
       authorization_ref,manifest_hash,manifest,operator_id,classifier_version)
      VALUES($1,$2,$3,$4,1,$5,$6,$1,$7::jsonb,$8,$9)`,
    [recoveryId,TENANT,ROOT,SOURCE_GRANT,plan.manifest.researchMissionId,
      plan.manifest.authorizationRef,JSON.stringify(plan.manifest),String(actor.id),CLASSIFIER]);
    await db.query(`UPDATE scout_candidate_work SET state='deferred',next_attempt_at=clock_timestamp(),updated_at=clock_timestamp()
      WHERE tenant_id=$1 AND search_fingerprint=$2 AND plan_version=$3 AND ticket_version=$4
        AND candidate_key=ANY($5::text[])`, [TENANT,row.search_fingerprint,row.plan_version,row.ticket_version,keys]);
    const claims = await ticketStore.claimDue({ dependencyKey: `historical-facility-recovery:${recoveryId}`,
      limit: 8, candidateKeys: keys, db });
    if (claims.length !== 8) fail('facility_recovery_claim_incomplete');
    // Incomplete claims cannot be picked up by a later normal backlog pass.
    await db.query(`UPDATE scout_candidate_work SET next_attempt_at='infinity'
      WHERE tenant_id=$1 AND search_fingerprint=$2 AND plan_version=$3 AND ticket_version=$4
        AND candidate_key=ANY($5::text[])`, [TENANT,row.search_fingerprint,row.plan_version,row.ticket_version,keys]);
    for (const claim of claims) {
      const item = plan.manifest.items.find(x => x.candidateKey === claim.candidateKey);
      await db.query(`INSERT INTO scout_historical_facility_recovery_items
        (recovery_id,tenant_id,research_mission_id,search_fingerprint,plan_version,ticket_version,candidate_key,
         place_id,original_state,original_reason,original_outcome,original_attempts,attempt_token,classifier_version)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13,$14)`,
      [recoveryId,TENANT,plan.manifest.researchMissionId,row.search_fingerprint,row.plan_version,row.ticket_version,
        claim.candidateKey,item.placeId,item.originalState,item.originalReason,
        JSON.stringify(plan.rows.find(x => x.candidate_key === claim.candidateKey).outcome_evidence),
        item.originalAttempts,claim.claimToken,CLASSIFIER]);
    }
    return { claims, program: plan.program, source: plan.source, scope: plan.scope,
      missionId: plan.manifest.researchMissionId };
  });
  const ticketStore = createCandidateTicketStore({ pool, tenantId: TENANT,
    fingerprint: claimed.claims[0].refs[0].fingerprint,
    planVersion: claimed.claims[0].refs[0].planVersion,
    ticketVersion: claimed.claims[0].refs[0].ticketVersion });
  const store = new GovernedOutboundStore(pool, TENANT);
  const scope = claimed.scope;
  const allowedCities = max.resolveScoutRampAllowedCities(scope);
  for (const claim of claimed.claims) {
    const item = (await pool.query(`SELECT id FROM scout_historical_facility_recovery_items
      WHERE recovery_id=$1 AND candidate_key=$2`, [recoveryId,claim.candidateKey])).rows[0];
    const company = claimedCompanies([claim], TENANT, [], { holdExistingResearchDeferrals: false })[0];
    const ticketPass = {
      renew: refs => ticketStore.renew(refs).then(() => true),
      finish: (refs, outcome, write) => ticketStore.finish(refs,
        { ...outcome, dependencyKey: `historical-facility-recovery:${recoveryId}` }, async db => {
          const result = write ? await write(db) : null;
          const candidateId = result?.rows?.[0]?.id || null;
          const updated = await db.query(`UPDATE scout_historical_facility_recovery_items SET state='finished',
            final_state=$2,final_reason=$3,final_evidence=$4::jsonb,candidate_id=$5,finished_at=clock_timestamp()
            WHERE id=$1 AND state='claimed' AND attempt_token=$6::uuid RETURNING id`,
          [item.id,outcome.state,outcome.reason,JSON.stringify(outcome.evidence || null),candidateId,claim.claimToken]);
          if (updated.rowCount !== 1) fail('facility_recovery_audit_write_failed');
          return result;
        }),
    };
    await max.persistDiscoveredCompanies(pool, store, { companies: [company], tenantId: TENANT,
      scoutContext: { scope, source: claimed.source, allowedCities, serviceAreas: allowedCities,
        authorizedTenantId: TENANT, program: claimed.program, investigateBusinessEvidence: false,
        businessEvidenceNotAuthorized: true, ticketPass,
        researchCandidateSink: { researchMissionId: claimed.missionId, recoveryItemId: item.id,
          candidateKey: claim.candidateKey, claimToken: claim.claimToken } } });
  }
  return inspect(pool, recoveryId);
}

module.exports = { PLACE_IDS, SOURCE_CYCLE, SOURCE_GRANT, CLASSIFIER, preview, execute, inspect, assertRecoveryWrite };
