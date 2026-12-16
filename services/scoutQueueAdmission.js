'use strict';

// Only independently reviewed, first-party organization pages are importable.
// No HTTP transport, signing key, queue mutation, or authority from queue notes.
const { createHash, createPublicKey, verify } = require('node:crypto');
const { canonicalJson } = require('./scoutCandidateTickets');
const { hash, error, transaction } = require('./scoutBoundedAcquisitionBudget');
const { statementHash } = require('./paigeGovernancePolicy');
const { extractFacilityBuyerStatements } = require('./scoutFacilityBuyerEvidenceCompletion');
const { extractFirstPartyBusinessObservations } = require('../utils/websiteFirstPartyBusinessEvidence');
const { normalizeDomain, resolveOfficialEnrichmentDomain } = require('../utils/canonicalEmailEligibility');
const H = require('../utils/scoutUnenrichedQueueHygiene');
const Q = require('./acquisitionFacilityBuyerQualification');
const decisions = require('./acquisitionCandidateDecision');
const operation = 'scout_queue_contact_verify_promote_internal_v1';
const ref = s => typeof s === 'string' && /^[a-zA-Z0-9_.:@-]{1,180}$/.test(s);
const exact = (o, keys) => o && Object.keys(o).sort().join(' ') === keys.split(' ').sort().join(' ');
const instant = s => typeof s === 'string' && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{3})?Z$/.test(s)
  ? Date.parse(s) : NaN;
function need(ok, reason) {
  if (!ok) throw error('scout_queue_' + reason);
}
async function clock(db) {
  return +(await db.query('SELECT t AS instant FROM clock_timestamp() t')).rows[0].instant;
}

function ordinary(row) {
  need(row?.client_id === 10 && row.source === 'max_buffer_replenishment', 'ordinary_only');
  // The ordinary writer omits this marker. Its presence denotes a separate
  // facility decision. Never reinterpret retention, an old flag or malformed
  // notes as permission to graduate a research candidate.
  need(!/facility_decision\s*:/i.test(row.notes || ''), 'facility_hold');
}

function validateReview(row, review, signature, now) {
  ordinary(row);
  need(exact(review,'tenantId candidateId queueHash verifiedAt verifiedBy pages') &&
    review.tenantId === '10' && review.candidateId === row.id && review.queueHash === hash(row) &&
    ref(review.verifiedBy) && instant(review.verifiedAt) <= now &&
    Array.isArray(review.pages) && review.pages.length > 0, 'review_scope');
  let valid = false;
  try {
    const root = JSON.parse(process.env.SCOUT_P0_QUEUE_REVIEWER);
    need(typeof root.publicKey === 'string' && root.publicKey.startsWith('-----BEGIN PUBLIC KEY-----'), 'review_key');
    const key = createPublicKey(root.publicKey);
    valid = root.id === review.verifiedBy && key.asymmetricKeyType === 'ed25519' &&
      typeof signature === 'string' && verify(null, Buffer.from(canonicalJson(review)), key, Buffer.from(signature,'base64'));
  } catch { /* no configured reviewer or invalid signature */ }
  need(valid, 'review_signature');
}

// Reproduce the observed statement with Scout's actual extractors. The reviewer
// selects the statement hashes. A capture alone never confers verified status.
function materialize(row, review, captures) {
  const domain = resolveOfficialEnrichmentDomain(row);
  const notes = H.extractQualificationEvidenceFromNotes(row.notes);
  const records = [], seen = new Set(), identities = new Set();
  need(domain && Array.isArray(captures) && captures.length === review.pages.length, 'captures');
  for (const [i,p] of review.pages.entries()) {
    const text = captures[i];
    need(exact(p,'sourceSystem sourceRecordId sourceUrl capturedAt snapshotSha256 statements') &&
      p.sourceSystem === 'company_website' && ref(p.sourceRecordId) && !identities.has(p.sourceRecordId) &&
      instant(p.capturedAt) <= instant(review.verifiedAt) && typeof text === 'string' &&
      createHash('sha256').update(text).digest('hex') === p.snapshotSha256 &&
      Array.isArray(p.statements) && p.statements.length, 'snapshot');
    identities.add(p.sourceRecordId);
    const u = new URL(p.sourceUrl);
    need(u.protocol === 'https:' && !u.username && !u.password && !u.port && !u.search && !u.hash &&
      normalizeDomain(u.hostname) === domain, 'source_domain');
    const pages = [{url:p.sourceUrl,text}];
    const facts = extractFacilityBuyerStatements(pages,domain);
    const quotes = extractFirstPartyBusinessObservations(pages,domain) || [];
    for (const sha of p.statements) {
      const hits = notes.filter(x=>statementHash(x.statement) === sha);
      need(!seen.has(sha) && hits.length === 1, 'statement');
      seen.add(sha);
      const x = hits[0];
      const fact = facts.find(y=>y.statement === x.statement);
      const observedAt = x.observed_at || x.observedAt;
      const urls = [x.source_url,x.sourceUrl].filter(Boolean);
      const quote = quotes.some(y=>y.quote === x.statement);
      need((fact || quote) && x.source === p.sourceSystem && instant(observedAt) <= instant(review.verifiedAt) &&
        (urls.length || quote) && urls.every(url=>url === p.sourceUrl) &&
        (!x.sourceRecordId || x.sourceRecordId === p.sourceRecordId) &&
        !x.eventId && !x.event_id && !/trigger|opening|expansion|new_location|contract_renewal/i.test(x.kind || x.type || '') &&
        fact?.kind !== 'contract_renewal', 'provenance');
      const id = 'scout_source_' + hash([review.tenantId,row.id,p.sourceSystem,p.sourceRecordId,sha]);
      need((!x.id || x.id === id) &&
        [x.tenantId,x.tenant_id,x.provenance?.tenantId].every(v=>v == null || v === '10') &&
        [x.candidateId,x.candidate_id,x.provenance?.candidateId].every(v=>v == null || v === row.id), 'identity');
      const body = {tenantId:'10',candidateId:row.id,statement:x.statement,source:p.sourceSystem,
        sourceUrl:p.sourceUrl,observedAt,kind:fact?.kind || 'website_observation'};
      const metadata = {paigeEvidenceStatus:'verified',verifiedBy:review.verifiedBy,verifiedAt:review.verifiedAt,
        sourceSystem:p.sourceSystem,sourceRecordId:p.sourceRecordId,capturedAt:p.capturedAt,
        snapshotSha256:p.snapshotSha256,statementHash:sha,reviewHash:hash(review)};
      records.push({id,body,metadata});
    }
  }
  const evidence = records.map(({id,body})=>({id,...body}));
  need(Q.hasSubstantiveBuyerEvidence(Q.normalizedEvidenceRows({evidence})), 'insufficient_verified');
  return {records,evidence};
}

function requireCurrent(a, ctx, row, now) {
  need(a?.operation === operation && a.release === process.env.RENDER_GIT_COMMIT &&
    /^[a-f0-9]{40}$/.test(a.release) && Object.entries(ctx.keys).every(([k,v])=>a[k]===v) &&
    a.candidateId === row.id && a.queueHash === hash(row) &&
    instant(a.expiresAt)>now && ref(a.approvalRef) && ref(a.approvedBy), 'admission');
  need(exact(a,'tenantId programId missionId binding candidateId queueHash release operation expiresAt review signature evidenceHash approvalRef approvedBy planHash'),'admission');
  const {approvalRef,approvedBy,planHash,...plan} = a;
  need(planHash===hash(plan) && approvedBy!==a.review?.verifiedBy, 'approval');
  validateReview(row,a.review,a.signature,now);
}

async function readCurrent(db,ctx,row,promotionId=null) {
  ordinary(row);
  const rows = (await db.query(
    "SELECT * FROM acquisition_candidate_decisions WHERE tenant_id='10' AND candidate_id=$1",[row.id])).rows;
  // Ambiguous histories, any superseding hold and competing admissions all
  // stop this non-renewable operation. Never pick an arbitrary tied decision.
  const prior = rows.filter(d=>d.id!==promotionId);
  need(prior.length===1 && (!promotionId || rows.some(d=>d.id===promotionId)), 'admission_conflict');
  const d = prior[0], r = d.record, a = r.policyVersions?.scoutQueueAdmission;
  need(d.disposition==='pursue' && r.disposition==='pursue' && r.candidateId===row.id && r.tenantId==='10' &&
    !d.company_id && !d.prospect_id && d.mission_id===ctx.keys.missionId && d.program_id===ctx.keys.programId &&
    r.missionId===d.mission_id && r.programId===d.program_id && decisions.recordHash(r)===d.record_hash,'decision');
  requireCurrent(a,ctx,row,await clock(db));
  const ids = r.evidence.map(x=>x.id);
  const {rows:records} = await db.query(`SELECT id,body,metadata FROM knowledge_evidence
    WHERE tenant_id='10' AND id=ANY($1::text[]) ORDER BY array_position($1::text[],id)`,[ids]);
  need(records.length===ids.length && hash(records)===a.evidenceHash &&
    hash(Q.normalizedEvidenceRows({evidence:records.map(({id,body})=>({id,...body}))}))===hash(r.evidence), 'source_changed');
  // Re-bind the persisted records to the signed selection, even if someone
  // changed both the stored metadata and the copy on a decision.
  const selected = a.review.pages.flatMap(page=>page.statements.map(sha=>({page,sha})));
  need(selected.length===records.length && records.every(({id,body,metadata},i)=>{
    const {page,sha}=selected[i];
    return body.tenantId==='10' && body.candidateId===row.id && body.source===page.sourceSystem &&
      body.sourceUrl===page.sourceUrl && statementHash(body.statement)===sha &&
      metadata.statementHash===sha && metadata.reviewHash===hash(a.review) &&
      metadata.paigeEvidenceStatus==='verified' && metadata.verifiedBy===a.review.verifiedBy &&
      metadata.verifiedAt===a.review.verifiedAt && metadata.sourceRecordId===page.sourceRecordId &&
      metadata.snapshotSha256===page.snapshotSha256 && metadata.sourceSystem===page.sourceSystem &&
      metadata.capturedAt===page.capturedAt &&
      id==='scout_source_'+hash(['10',row.id,page.sourceSystem,page.sourceRecordId,sha]);
  }),'source_changed');
  return {id:d.id,evidence:r.evidence,slot:hash([hash(row),d.record_hash])};
}

// Only the offline operator entry point calls this. Preview never writes. The
// separate operator approval pins the exact review, policy, operation and expiry.
async function processAdmission(pool, packet, approval=null) {
  const P = require('./scoutQueueRecoveryPolicy');
  return transaction(pool, async db=>{
    if (!approval) await db.query('SET TRANSACTION READ ONLY');
    else await db.query("SELECT pg_advisory_xact_lock(hashtextextended('scout:10:queue-only:v1',0))");
    need(process.env.SCOUT_P0_QUEUE_ENABLED !== 'true','active');
    need(exact(packet,'review signature captures expiresAt operation') && packet.operation===operation,'operation');
    const {review,signature,captures,expiresAt} = packet;
    const ctx = await P.binding(db);
    const row = (await P.candidates(db,ctx,approval ? review.candidateId : null))
      .find(x=>x.row.id===review.candidateId)?.row;
    need(row,'candidate');
    const now = await clock(db);
    validateReview(row,review,signature,now);
    P.preliminary(row,ctx);
    const {records,evidence} = materialize(row,review,captures);
    const plan = {...ctx.keys,candidateId:row.id,queueHash:hash(row),release:process.env.RENDER_GIT_COMMIT,
      operation,expiresAt,review,signature,evidenceHash:hash(records)};
    need(instant(expiresAt)>now && /^[0-9a-f]{40}$/.test(plan.release),'expiry');
    need(!await decisions.latestDecision(db,{tenantId:'10',candidateId:row.id}), 'admission_conflict');
    const summary = {applied:false,planHash:hash(plan),candidateHash:hash(row.id),evidenceCount:records.length,
      operation,release:plan.release,binding:plan.binding,expiresAt,reviewHash:hash(review)};
    if (!approval) return summary;
    need(exact(approval,'planHash approvalRef approvedBy') && approval.planHash===summary.planHash,'approval');
    const admission = {...plan,...approval};
    requireCurrent(admission,ctx,row,now);
    for (const {id,body,metadata} of records) {
      await db.query(`INSERT INTO knowledge_evidence(tenant_id,id,body,metadata,created_at,updated_at)
        VALUES ('10',$1,$2,$3,clock_timestamp(),clock_timestamp())`,[id,body,metadata]);
    }
    const {evaluation} = await P.evaluate(db,ctx,row,evidence,
      require('./scoutFacilityBuyerEvidenceCompletion').readPendingContactResolution(row.notes));
    const decision = await decisions.persistDecision(db,{...evaluation.record,tenantId:'10',candidateId:row.id,
      missionId:plan.missionId,programId:plan.programId,disposition:evaluation.disposition,
      policyVersions:{scoutQueueAdmission:admission}});
    need(decision.persisted,'decision');
    await readCurrent(db,await P.binding(db),row);
    return {...summary,applied:true,decisionId:decision.id};
  });
}

module.exports = {processAdmission,readCurrent,operation};
