const pool = require('./db');
const { withResearchProviderScope, isResearchProviderControlError } = require('./utils/anchorResearchProviderPause');
const { logResearchProviderBlock } = require('./utils/researchProviderBlockLog');
const { ensureScoutUnenrichedTable } = require('./utils/scoutUnenrichedSchema');
const { ensureEmailVerificationColumns } = require('./utils/emailVerificationSchema');
const { ENRICHABLE_SCOUT_VERTICALS } = require('./utils/replenishmentVertical');

const { buildEnrichmentEligibilitySql, LONG_HOLD_AFTER_ATTEMPT } = require('./utils/scoutEnrichmentEligibility');

const AGENT_NAME = 'scout_unenriched_enrichment';
const ANCHOR_CLIENT_ID = 10;
const DEFAULT_LIMIT = 5;
const DEFAULT_RETRY_HOURS = 7 * 24;
const DEFAULT_MAX_ATTEMPTS = LONG_HOLD_AFTER_ATTEMPT;
const SCHEDULED_HOUR_ET = 17;
const ANCHOR_PRIORITY_VERTICALS = ENRICHABLE_SCOUT_VERTICALS;

const ENRICHMENT_ELIGIBILITY_SQL = buildEnrichmentEligibilitySql({
  unrestrictedVerticals: true,
  maxAttempts: '$2', retryInterval: "($3::numeric * INTERVAL '1 hour')",
});
// Only the separately authorized, premises-scoped candidate path may admit
// these canonical facility classifications. The batch selector keeps its
// unchanged Tenant 10 vertical list.
const GOVERNED_FACILITY_CATEGORIES = Object.freeze({
  medical: new Set(['medical']), school: new Set(['school', 'early_learning']),
  early_learning: new Set(['early_learning']),
});
function governedVerticals(candidate, records) {
  const { evaluateCandidate } = require('./services/scoutCandidateMaturity');
  const { routeCandidate } = require('./services/scoutCandidateRouting');
  const maturity = evaluateCandidate(candidate, records);
  const route = routeCandidate(candidate, records);
  if (maturity.targetProfileFit !== 'supported' || !route.maturityAssessmentCurrent
    || !['relationship_only', 'trigger_only', 'both'].includes(route.pathway)
    || route.conflictingEvidence.length) return ANCHOR_PRIORITY_VERTICALS;
  const categories = GOVERNED_FACILITY_CATEGORIES[candidate.vertical];
  return categories?.has(maturity.facilityCategory)
    ? [...ANCHOR_PRIORITY_VERTICALS, candidate.vertical] : ANCHOR_PRIORITY_VERTICALS;
}

// Candidate-bound path is deliberately separate from runScoped's batch and
// promotion loop. It cannot select other queue rows or create a CRM prospect.
// The caller supplies a separately authorized provider port; tests use a
// synthetic one. No scheduler invokes this entry point.
async function runGovernedCandidate(input) {
  return assessOrRun(input,false);
}
async function previewGovernedMonidCandidate(db,authority) {
  if(authority?.providers?.[0]!=='monid')throw Object.assign(Error('monid_required'),{code:'monid_required'});
  return assessOrRun({db,authority},true);
}
async function assessOrRun({ db, authority, provider, now = new Date(), isolated = false }, previewOnly) {
  if (!db?.query || (!previewOnly && !db?.connect)) throw Object.assign(new Error('governed_database_required'), { code: 'governed_database_required' });
  const monid = !isolated && authority?.providers?.[0] === 'monid';
  if (monid) authority = structuredClone(authority);
  if (isolated ? (authority?.providers?.length !== 1 || authority.providers[0] !== 'synthetic'
    || !provider?.request || authority.maxSpendUsd !== 0)
    : monid ? provider != null || !require('./services/anchorMonidCandidate').validPlan(authority)
    : (provider != null || authority?.providers?.length !== 1
      || !['prospeo','hunter'].includes(authority.providers[0])
      || JSON.stringify(authority.sourceTypes) !== JSON.stringify(['provider_api'])
      || !Number.isFinite(authority.providerCostUsd?.[authority.providers[0]])
      || authority.providerCostUsd[authority.providers[0]] <= 0))
    throw Object.assign(new Error('governed_provider_contract'), { code: 'governed_provider_contract' });
  const H = require('./services/scoutCandidateEnrichmentHandoff');
  const { hash } = require('./services/scoutBoundedAcquisitionBudget');
  const { GovernedOutboundStore } = require('./services/governedOutboundStore');
  const { classifyInventoryOwnership } = require('./services/outboundInventory');
  const candidate = (await db.query(`SELECT * FROM scout_research_candidates
    WHERE tenant_id='10' AND id::text=$1 AND research_mission_id=$2`,
  [String(authority?.candidateId || ''), authority?.missionId || ''])).rows[0];
  if (!candidate || !candidate.reconciled_at || !candidate.reconciled_queue_id)
    throw Object.assign(new Error('governed_candidate_not_reconciled'), { code: 'governed_candidate_not_reconciled' });
  H.validateAuthority(authority, 'enrichment', candidate, require('./services/scoutCandidateMaturity').premisesKey(candidate), true, now);
  if (String(authority.queueId || '') !== String(candidate.reconciled_queue_id))
    throw Object.assign(new Error('governed_queue_identity'), { code: 'governed_queue_identity' });
  const records = (await db.query(`SELECT * FROM scout_candidate_maturity_records
    WHERE tenant_id='10' AND research_candidate_id=$1 ORDER BY created_at,id`, [candidate.id])).rows;
  const queue = (await db.query(`SELECT u.*, ${monid ? "to_jsonb(u) AS snapshot," : ""}(${ENRICHMENT_ELIGIBILITY_SQL}) AS eligibility
    FROM scout_unenriched u WHERE u.client_id=$1 AND u.id::text=$4`,
  [10, DEFAULT_MAX_ATTEMPTS, DEFAULT_RETRY_HOURS, String(candidate.reconciled_queue_id),
    governedVerticals(candidate, records)])).rows[0];
  if (!queue || queue.source !== 'governed_research_reconciliation'
    || queue.eligibility !== 'eligible_now'
    || String(queue.domain).toLowerCase() !== String(candidate.domain).toLowerCase()
    || String(queue.company).trim().toLowerCase() !== String(candidate.company).trim().toLowerCase()
    || queue.vertical !== candidate.vertical || String(queue.location || '') !== String(candidate.location || ''))
    throw Object.assign(new Error('governed_queue_policy_or_identity'), { code: 'governed_queue_policy_or_identity' });
  const store = new GovernedOutboundStore(db, '10');
  const ownership = await classifyInventoryOwnership(store, { company: candidate.company, domain: candidate.domain,
    website: candidate.website_url, location: candidate.location }, { pool: db, clientId: 10 });
  const suppressed = await store.preContactSuppression({ candidateId: String(candidate.id),
    queueId: String(queue.id), premisesKey: require('./services/scoutCandidateMaturity').premisesKey(candidate),
    company: candidate.company, domain: candidate.domain, website: candidate.website_url });
  const assessment = H.assessEnrichmentEligibility({ candidate, records, ownership,
    reconciliation: { reconciledAt: candidate.reconciled_at, queueId: candidate.reconciled_queue_id }, queue,
    suppression: Boolean(suppressed), contactRestriction: Boolean(suppressed),
    policy: { tenantId: '10', routingPolicyVersion: require('./services/scoutCandidateRouting').POLICY_VERSION,
      status: 'allowed' }, authority });
  if (!assessment.executionPermitted) throw Object.assign(new Error('governed_eligibility_blocked'),
    { code: 'governed_eligibility_blocked', assessment });
  if(previewOnly)return {eligible:true,candidateId:String(candidate.id),queueId:String(queue.id)};
  const receiptStore = {
    async claim(receipt) {
      const result = await db.query(`INSERT INTO scout_candidate_execution_receipts
        (authority_id,kind,tenant_id,research_mission_id,candidate_ids,authority_hash,status)
        VALUES($1,'enrichment','10',$2,ARRAY[$3::bigint],$4,'claimed') ON CONFLICT DO NOTHING`,
      [receipt.authorityId, authority.missionId, candidate.id, hash(authority)]);
      return result.rowCount === 1;
    },
    async reserve(id, request, maxRequests, maxSpendUsd) {
      const cost = authority.providerCostUsd?.[request.provider];
      if (typeof cost !== 'number' || !Number.isFinite(cost) || cost < 0) return false;
      const result = await db.query(`UPDATE scout_candidate_execution_receipts
        SET request_count=request_count+1,reserved_spend_usd=reserved_spend_usd+$2
        WHERE authority_id=$1 AND status='claimed' AND request_count<$3
          AND reserved_spend_usd+$2<=$4 RETURNING authority_id`, [id,cost,maxRequests,maxSpendUsd]);
      return result.rowCount === 1;
    },
    async append(id, event) {
      const updated = await db.query(`UPDATE scout_candidate_execution_receipts
        SET result=jsonb_set(result,'{events}',COALESCE(result->'events','[]'::jsonb)||$2::jsonb),
          status=CASE WHEN $3 IN ('completed','failed') THEN $3 ELSE status END,
          completed_at=CASE WHEN $3 IN ('completed','failed') THEN clock_timestamp() ELSE completed_at END
        WHERE authority_id=$1 AND status='claimed'`, [id,JSON.stringify(event),event.status]);
      if (monid && updated.rowCount !== 1) throw new Error('monid_receipt_lost');
    },
  };
  const existingProvider = isolated ? provider : monid
    ? require('./services/anchorMonidCandidate').createMonidProvider({
      db, candidate, authority, premisesKey: assessment.premisesKey,
      async recheck() {
        const identity = { candidateId: String(candidate.id), queueId: String(queue.id),
          premisesKey: assessment.premisesKey, company: candidate.company, domain: candidate.domain,
          website: candidate.website_url, location: candidate.location };
        const current = await db.query(`SELECT u.id FROM scout_unenriched u
          WHERE u.client_id=10 AND u.id=$1 AND to_jsonb(u)=$2::jsonb`,
          [queue.id, queue.snapshot]);
        const owned = await classifyInventoryOwnership(store, identity, { pool: db, clientId: 10 });
        if (!current.rowCount || owned.kind !== require('./services/outboundInventory').OWNERSHIP_KINDS.CLEAR
          || await store.preContactSuppression(identity)) throw new Error('monid_eligibility_changed');
      },
    }) : { boundToExisting:true,
    async request({ request }) {
      const result = await require('./leadgen').runGovernedContactProvider(request.provider,queue.domain,'10');
      const cost = authority.providerCostUsd[request.provider]; // reserved upper bound
      return { provider:request.provider,sourceType:'provider_api',spendUsd:cost,
        findings:result ? [{ tenantId:'10',candidateId:Number(candidate.id),premisesKey:assessment.premisesKey,
          contactIdentity:result.contact || null,professionalRole:result.title || null,
          organizationAffiliation:candidate.company,contactRoute:result.email || null,
          contactVerification:'unverified',sourceRef:request.provider==='prospeo'
            ? 'https://api.prospeo.io/search-person' : 'https://api.hunter.io/v2/domain-search',
          sourceType:'provider_api',observedAt:new Date().toISOString(),
          statement:`${request.provider} returned a professional contact route for ${candidate.company}` }] : [] };
    } };
  return H.executeEnrichment({ candidate, records, assessment, authority, queue,
    provider:existingProvider, receiptStore, now, isolated,
    suppressContact: async finding => {
      if (monid && (await db.query('SELECT 1 FROM prospects WHERE lower(email)=lower($1) LIMIT 1',
        [finding.contactRoute])).rowCount) return 'duplicate_email';
      return store.suppression({ candidateId:String(candidate.id), company:candidate.company,
        domain:candidate.domain,email:finding.contactRoute || '',companyId:'' });
    } });
}

function easternParts(now = new Date()) {
  const values = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/New_York',
    weekday: 'short',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    hourCycle: 'h23',
  }).formatToParts(now);
  const get = type => values.find(value => value.type === type)?.value;
  return {
    weekday: get('weekday'),
    date: `${get('year')}-${get('month')}-${get('day')}`,
    hour: Number(get('hour')),
  };
}

function scheduledWindowOpen(now = new Date()) {
  const local = easternParts(now);
  return ['Mon', 'Tue', 'Wed', 'Thu', 'Fri'].includes(local.weekday) && local.hour >= SCHEDULED_HOUR_ET;
}

async function logRun(clientId, payload, status = 'success', error = null, db = pool) {
  await db.query(`
    INSERT INTO agent_log (agent_name, action, payload, status, error_msg, ran_at, client_id)
    VALUES ($1, 'retry_unenriched', $2::jsonb, $3, $4, NOW(), $5)
  `, [AGENT_NAME, JSON.stringify(payload), status, error, clientId]);
}

async function run(params = {}) {
  const tenantId = params.client_id ?? params.clientId ?? ANCHOR_CLIENT_ID;
  try {
    return await withResearchProviderScope(tenantId, () => params.client_id != null && params.clientId != null
      ? withResearchProviderScope(params.clientId, () => runScoped(params))
      : runScoped(params));
  } catch (error) {
    await logResearchProviderBlock({ agentName: AGENT_NAME, action: 'retry_unenriched', clientId: tenantId,
      error, trigger: params.trigger || null, db: params.db || pool });
    throw error;
  }
}

async function runScoped(params = {}) {
  const clientId = Number(params.client_id || params.clientId || ANCHOR_CLIENT_ID);
  const limit = Math.max(1, Math.min(Number(params.limit || DEFAULT_LIMIT), DEFAULT_LIMIT));
  const retryHours = Math.max(1, Number(params.retryHours || DEFAULT_RETRY_HOURS));
  const maxAttempts = Math.max(1, Number(params.maxAttempts || DEFAULT_MAX_ATTEMPTS));
  const verticals = Array.isArray(params.verticals)
    ? params.verticals
    : clientId === ANCHOR_CLIENT_ID ? ANCHOR_PRIORITY_VERTICALS : null;
  const db = params.db || pool;
  const promote = params.promote || require('./scripts/promoteUnenriched').promoteRecord;

  await ensureScoutUnenrichedTable(db);
  await ensureEmailVerificationColumns(db);

  // Anchor inserts first attempts with a NULL timestamp. PostgreSQL sorts
  // those behind every dated retry. Move just the first eligible untried
  // row ahead of the backlog, preserving the order of the remaining slots.
  const firstAttemptPriority = clientId === ANCHOR_CLIENT_ID ? `
    CASE WHEN COALESCE(enrichment_attempts, 0) = 0 AND ROW_NUMBER() OVER (
      PARTITION BY COALESCE(enrichment_attempts, 0) = 0
      ORDER BY last_attempt_at ASC, id ASC
    ) = 1 THEN 0 ELSE 1 END,` : '';
  const rows = await db.query(`
    SELECT *
    FROM scout_unenriched
    WHERE client_id = $1
      AND COALESCE(source,'') <> 'governed_research_reconciliation'
      AND (${ENRICHMENT_ELIGIBILITY_SQL}) = 'eligible_now'
    ORDER BY ${firstAttemptPriority} last_attempt_at ASC, id ASC
    LIMIT $4
  `, [clientId, maxAttempts, retryHours, limit, verticals]);

  const { emptyTelemetry: emptyBuyerEvidenceTelemetry } = require('./services/scoutFacilityBuyerEvidenceCompletion');
  const summary = {
    client_id: clientId,
    considered: rows.rows.length,
    promoted: 0,
    recovered: 0,
    unresolved: 0,
    failed: 0,
    emailResolved: 0,
    emailVerified: 0,
    buyerEvidenceCompletion: emptyBuyerEvidenceTelemetry(),
    outcomes: [],
    limit,
    retry_hours: retryHours,
    verticals,
  };

  function mergeBuyerEvidenceTelemetry(left, right) {
    if (!right) return left;
    const merged = { ...left, reasonCounts: { ...(left.reasonCounts || {}) } };
    for (const key of Object.keys(left)) {
      if (key === 'reasonCounts') continue;
      merged[key] = Number(left[key] || 0) + Number(right[key] || 0);
    }
    for (const [reason, count] of Object.entries(right.reasonCounts || {})) {
      merged.reasonCounts[reason] = (merged.reasonCounts[reason] || 0) + count;
    }
    return merged;
  }
  const promotionIds = [];
  require('./services/scoutPromotionCohort').retainPromotionIds(summary, promotionIds);
  for (const record of rows.rows) {
    let controlRejected = false;
    try {
      const result = await withResearchProviderScope(record.client_id, () => promote(record, { db }));
      summary.outcomes.push({ company: record.company, domain: record.domain,
        emailResolved: result?.emailResolved === true, emailVerified: result?.emailVerified === true,
        promoted: result?.promoted === true, recovered: result?.recovered === true, reason: result?.reason || null });
      const promoted = result === true || result?.promoted === true;
      const recovered = result?.recovered === true;
      if (result?.emailResolved) summary.emailResolved++;
      if (result?.emailVerified) summary.emailVerified++;
      if (result?.buyerEvidenceCompletion) {
        summary.buyerEvidenceCompletion = mergeBuyerEvidenceTelemetry(
          summary.buyerEvidenceCompletion,
          result.buyerEvidenceCompletion,
        );
      }
      if (promoted || recovered) promotionIds.push(result?.prospectId ?? null);
      if (promoted) summary.promoted++;
      else if (recovered) summary.recovered++;
      else summary.unresolved++;
      await require('./utils/scoutUnenrichedQueueHygiene').finalizeScoutUnenrichedPromotion(db, record, result);
    } catch (error) {
      controlRejected = isResearchProviderControlError(error);
      if (controlRejected) throw error;
      summary.failed++;
      await db.query(`
        UPDATE scout_unenriched
        SET enrichment_attempts = enrichment_attempts + 1,
            last_attempt_at = NOW(),
            notes = COALESCE(notes, '') || ' | automatic retry failed'
        WHERE id = $1 AND client_id = $2
      `, [record.id, clientId]);
      console.error(`[${AGENT_NAME}] ${record.domain || record.company || record.id}: ${error.message}`);
    } finally {
      // Verification and binding rejections also consume an attempt. Otherwise
      // the next batch immediately selects the same permanently invalid row.
      // A pause is not a failed candidate or a consumed enrichment attempt.
      if (!controlRejected) {
        await db.query(`UPDATE scout_unenriched SET enrichment_attempts = GREATEST(COALESCE(enrichment_attempts, 0), $3),
          last_attempt_at = NOW() WHERE id = $1 AND client_id = $2`,
        [record.id, clientId, Number(record.enrichment_attempts || 0) + 1]);
      }
    }
  }

  // agent_log_status_check does not accept 'partial'. Per-row failures stay in
  // summary.failed; a rejected log write must not discard completed promotions
  // or abort the Max replenishment cycle that called this batch.
  await logRun(clientId, summary, 'success', summary.failed ? `${summary.failed} row(s) failed` : null, db)
    .catch(error => console.error(`[${AGENT_NAME}] run log failed: ${error.message}`));
  console.log(`[${AGENT_NAME}] ${JSON.stringify(summary)}`);
  return summary;
}

function startAnchorUnenrichedEnrichmentScheduler({ queueOnly = false, autonomous = false } = {}) {
  const governed = queueOnly || autonomous;
  if (!governed && (process.env.SCOUT_P0_QUEUE_ENABLED === 'true' || process.env.SCOUT_P0_AUTONOMOUS_ENABLED === 'true')) return;
  let lastRunDate = null;
  let running = false;
  // A fresh release binding requires a process restart. Cache the signed
  // schedule hint for that process only. It does not authorize execution.
  let singleWindow;
  let checking = false;
  const checkWindow = async () => {
    checking = true;
    try {
      singleWindow = await require('./services/scoutAutonomousAuthority').bedfordHint(pool);
    } catch {
      console.error('[scout_queue] scheduled recovery held', 'schedule_unavailable');
      return;
    } finally { checking = false; }
    return tick();
  };
  const tick = () => {
    if (running || checking) return;
    if (autonomous && singleWindow === undefined) return checkWindow();
    const now = new Date();
    const local = easternParts(now);
    if (lastRunDate === local.date) return;
    if (singleWindow) {
      if (!require('./services/scoutBedfordWindow').active(singleWindow, now)) return;
    } else {
      if (!scheduledWindowOpen(now)) return;
      if (governed && (local.hour !== SCHEDULED_HOUR_ET || now.getUTCMinutes() >= 15)) return;
    }
    running = true;
    lastRunDate = local.date;
    const job = governed ? require('./services/scoutQueueRecovery')[autonomous ? 'runAutonomousScheduled' : 'runScheduled'](pool)
      : run({ client_id: ANCHOR_CLIENT_ID, trigger: 'weekday_scheduler' });
    return job.catch(error => {
      if (governed) {
        console.error('[scout_queue] scheduled recovery held', error.code?.startsWith('scout_queue_') ? error.code : 'failed');
        return;
      }
      // A control rejection may retry after unpausing in the same daily window.
      // Ordinary failures retain the existing once-per-day scheduling behavior.
      if (isResearchProviderControlError(error)) lastRunDate = null;
      console.error(`[${AGENT_NAME}] scheduled run failed: ${error.message}`);
    }).finally(() => { running = false; });
  };
  setTimeout(tick, 30_000).unref();
  setInterval(tick, governed ? 60 * 1000 : 60 * 60 * 1000).unref();
}

module.exports = {
  run,
  runGovernedCandidate,
  previewGovernedMonidCandidate,
  startAnchorUnenrichedEnrichmentScheduler,
  _test: { ENRICHMENT_ELIGIBILITY_SQL, easternParts, scheduledWindowOpen, ANCHOR_PRIORITY_VERTICALS,
    DEFAULT_MAX_ATTEMPTS, governedVerticals },
};

if (require.main === module) {
  run({ client_id: process.env.ACTIVE_CLIENT_ID || ANCHOR_CLIENT_ID }).catch(error => {
    console.error(`[${AGENT_NAME}] Fatal: ${error.stack || error.message}`);
    process.exit(1);
  });
}
