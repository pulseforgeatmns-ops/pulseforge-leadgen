'use strict';

// Replay original captures against the retained observations. Only a separate
// password-confirmed operator session can admit those records.
const { createHash } = require('node:crypto');
const fresh = require('../utils/freshConfirmation');
const { operatorAllowlist, authorizeObjectiveAdmission } = require('./maxReliability/objectiveAdmissionAuthorization');
const verifier = 'scout_source_replay_v1';
const { hash, error, transaction } = require('./scoutBoundedAcquisitionBudget');
const { statementHash } = require('./paigeGovernancePolicy');
const { normalizeDomain, resolveOfficialEnrichmentDomain } = require('../utils/canonicalEmailEligibility');
const H = require('../utils/scoutUnenrichedQueueHygiene');
const {classifyStatement}=require('./scoutQualificationPolarity');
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

function validateReview(row, review, now) {
  ordinary(row);
  need(exact(review,'tenantId candidateId queueHash verifiedAt pages') &&
    review.tenantId === '10' && review.candidateId === row.id && review.queueHash === hash(row) &&
    instant(review.verifiedAt) <= now &&
    Array.isArray(review.pages) && review.pages.length > 0, 'review_scope');
}

async function operator(db,id,role) {
  const allowed = operatorAllowlist();
  need(allowed?.size===1 && allowed.has(id) &&
    (await authorizeObjectiveAdmission(db,{id},'10')).authorized,'operator');
  const {rows:[user]} = await db.query('SELECT role FROM users WHERE id=$1 AND active AND client_id=10',[id]);
  need(user && (!role || role===user.role) && (user.role==='admin' ||
    (id==='33' && user.role==='manager')), 'operator');
  return user.role;
}

function receipt(a,decisionId) {
  const {review,...fields}=a;
  return {...fields,decisionId,reviewHash:hash(review)};
}

// Keep the governed buyer categories (including a documented facility
// operator). Apply the same polarity and provenance gate to stored evidence.
// Only the server's pre-existing sealed review can supply a supplemental
// qualification row. Its original evidence policy still requires verified
// sources and a current operator. A packet cannot set this private marker.
const sealedReview=Symbol('sealedReview');
function reviewPolicy(row,qualificationRow,ctx) {
  if(!ctx.predecessorCycle || ctx.window || row.notes===qualificationRow.notes) return null;
  // qualificationRow has already verified the sealed queue hash, the
  // supplement and retained notes. Bind this choice to that same revision.
  const key=require('./scoutQueueRecoveryPolicy').subjectKey(row.id);
  const spec=require('../config/scoutQueueReview.json')[key];
  need(spec?.supplement && spec.queueHash===hash(row),'selection');
  return sealedReview;
}
function substantiveEvidence(evidence,company,policy) {
  const own=require('./scoutIntakeIdentity').speaker(company);
  // The optional, subjectless call is a content check only. All governed
  // paths supply the queue subject and must prove both parts of its binding.
  if(company!=null) need(own.business && own.premises,'insufficient_verified');
  const substantive=evidence.filter(x=>x.kind!=='identity_observation');
  const rows=Q.normalizedEvidenceRows({evidence:substantive});
  need(Q.hasSubstantiveBuyerEvidence(rows,{requireCurrentOperation:true,requirePurchaser:policy!==sealedReview,own}),
    'insufficient_verified');
  return substantive.filter(x=>classifyStatement(x.statement,own).usable);
}

function materialize(row, review, captures, policy) {
  const domain = resolveOfficialEnrichmentDomain(row);
  const notes = H.extractQualificationEvidenceFromNotes(row.notes);
  const records = [], seen = new Set(), identities = new Set();
  const identity=require('./scoutIntakeIdentity'), observations=[];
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
    observations.push(identity.qualificationPage(text,{name:row.company,location:row.location}));
  }
  need(identity.bound(observations.map(x=>x.association)),'intake_identity');
  for (const [i,p] of review.pages.entries()) {
    const {association}=observations[i];
    const {facts,quotes}=identity.statements(observations[i],p.sourceUrl,domain);
    for (const sha of p.statements) {
      const hits = notes.filter(x=>statementHash(x.statement) === sha);
      need(!seen.has(sha) && hits.length === 1, 'statement');
      seen.add(sha);
      const x = hits[0];
      const fact = facts.find(y=>y.statement === x.statement);
      const observedAt = x.observed_at || x.observedAt;
      const urls = [x.source_url,x.sourceUrl].filter(Boolean);
      const quote = quotes.some(y=>y.quote === x.statement) || (x.kind==='identity_observation' &&
        association.quote===x.statement);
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
        sourceUrl:p.sourceUrl,observedAt,kind:fact?.kind || (association.quote===x.statement ? 'identity_observation' : 'website_observation')};
      const metadata = {paigeEvidenceStatus:'verified',verifiedBy:verifier,verifiedAt:review.verifiedAt,
        sourceSystem:p.sourceSystem,sourceRecordId:p.sourceRecordId,capturedAt:p.capturedAt,
        snapshotSha256:p.snapshotSha256,statementHash:sha,reviewHash:hash(review),
        businessBinding:businessBinding(row)};
      records.push({id,body,metadata});
    }
  }
  const evidence = records.map(({id,body})=>({id,...body}));
  substantiveEvidence(evidence,row,policy);
  return {records,evidence};
}

// Bind the new attribution check to the immutable evidence hash. Old
// unscoped evidence cannot silently acquire this proof on promotion.
function businessBinding(row) {
  return hash(['scout_business_evidence_v14',row.id,row.company,row.domain,row.location]);
}

function requireCurrent(a, ctx, row, now, release = process.env.RENDER_GIT_COMMIT) {
  need(a?.operation === operation && a.release === release &&
    /^[a-f0-9]{40}$/.test(a.release) && Object.entries(ctx.keys).every(([k,v])=>a[k]===v) &&
    a.candidateId === row.id && a.queueHash === hash(row) &&
    instant(a.expiresAt)>now && ref(a.approvalRef) && ref(a.approvedBy), 'admission');
  need(exact(a,'tenantId programId missionId binding candidateId queueHash release operation expiresAt review approvedAt evidenceHash approvalRef approvedBy planHash'),'admission');
  const {approvalRef,approvedBy,approvedAt,planHash,...plan} = a;
  need(planHash===hash(plan) && instant(approvedAt)<=now && approvalRef===hash([planHash,approvedBy,approvedAt]), 'approval');
  validateReview(row,a.review,instant(approvedAt));
}

async function verifyStoredSources(db,row,r,a) {
  need(Array.isArray(r.evidence) && r.evidence.length && r.evidence.every(x=>x?.id),'source_changed');
  const ids = r.evidence.map(x=>x.id);
  // Autonomous receipts hash rows in ID order. Operator approvals hash
  // them in review order. Compare the decision in its own original order.
  const {rows:records} = await db.query(`SELECT id,body,metadata FROM knowledge_evidence
    WHERE tenant_id='10' AND id=ANY($1::text[]) ORDER BY array_position($1::text[],id)`,[ids]);
  const stored = a.review ? records : [...records].sort((a,b)=>a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  need(records.length===ids.length && hash(stored)===a.evidenceHash &&
    hash(Q.normalizedEvidenceRows({evidence:records.map(({id,body})=>({id,...body}))}))===hash(r.evidence), 'source_changed');
  if (!a.review) {
    const domain = resolveOfficialEnrichmentDomain(row);
    need(domain && records.every(({id,body,metadata:m})=>{
      const sha=statementHash(body.statement);
      const url=URL.parse(body.sourceUrl);
      return body.tenantId==='10' && body.candidateId===row.id && body.source==='company_website' &&
        url?.protocol==='https:' && !url.username && !url.password && !url.port && !url.search && !url.hash &&
        normalizeDomain(url.hostname)===domain && m?.businessBinding===businessBinding(row) &&
        m.paigeEvidenceStatus==='verified' && m.verifiedBy===verifier && m.sourceSystem===body.source &&
        m.statementHash===sha && instant(m.capturedAt)<=instant(m.verifiedAt) &&
        instant(body.observedAt)<=instant(m.verifiedAt) && /^[a-f0-9]{64}$/.test(m.snapshotSha256) &&
        m.sourceRecordId==='capture_'+hash([body.sourceUrl,m.capturedAt,m.snapshotSha256]) &&
        id==='scout_source_'+hash(['10',row.id,m.sourceSystem,m.sourceRecordId,sha]);
    }),'source_changed');
    return;
  }
  // Re-bind the persisted records to the approved selection, even if someone
  // changed both the stored metadata and the copy on a decision.
  const selected = a.review.pages.flatMap(page=>page.statements.map(sha=>({page,sha})));
  need(selected.length===records.length && records.every(({id,body,metadata},i)=>{
    const {page,sha}=selected[i];
    return body.tenantId==='10' && body.candidateId===row.id && body.source===page.sourceSystem &&
      body.sourceUrl===page.sourceUrl && statementHash(body.statement)===sha &&
      metadata.businessBinding===businessBinding(row) &&
      metadata.statementHash===sha && metadata.reviewHash===hash(a.review) &&
      metadata.paigeEvidenceStatus==='verified' && metadata.verifiedBy===verifier &&
      metadata.verifiedAt===a.review.verifiedAt && metadata.sourceRecordId===page.sourceRecordId &&
      metadata.snapshotSha256===page.snapshotSha256 && metadata.sourceSystem===page.sourceSystem &&
      metadata.capturedAt===page.capturedAt &&
      id==='scout_source_'+hash(['10',row.id,page.sourceSystem,page.sourceRecordId,sha]);
  }),'source_changed');
}

// Verify an already consumed approval at the time of issuance. This
// validates the recorded grant and never opens a new admission window.
function verifyConsumedGrant(grant,row,claim,audit,decisionId) {
  const {programId,missionId,release,slot}=claim;
  const keys={tenantId:'10',programId,missionId};
  requireCurrent(grant,{keys},row,instant(grant.approvedAt),release);
  need(hash(audit)===hash(receipt(grant,decisionId)) && slot,'approval');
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
  if (ctx.predecessorCycle) {
    need(a.approvedBy==='33','operator');
    require('./scoutQueueReview').assertAdmissible(row,a.review,a.expiresAt,ctx);
  }
  await operator(db,a.approvedBy,ctx.predecessorCycle?'manager':undefined);
  const audit = await db.query(`SELECT payload FROM acquisition_outbound_events
    WHERE id=$1 AND tenant_id='10' AND program_id=$2 AND event_type='scout_admission_approved'`,
    [a.approvalRef,a.programId]);
  need(audit.rowCount===1 && hash(audit.rows[0].payload)===hash(receipt(a,d.id)),'approval');
  await verifyStoredSources(db,row,r,a);
  const qualified=require('./scoutQueueReview').qualificationRow(row,ctx);
  substantiveEvidence(r.evidence,row,reviewPolicy(row,qualified,ctx));
  return {id:d.id,evidence:r.evidence,slot:hash([hash(row),d.record_hash])};
}

async function processAdmission(pool, packet, approval=null, actor=null) {
  const P = require('./scoutQueueRecoveryPolicy');
  let replayed=false;
  if (approval) {
    need(exact(approval,'planHash') && ['admin','manager'].includes(actor?.role),'approval');
    await operator(pool,actor.id,actor.role);
    need(await fresh.consume(pool,{sessionId:actor.sessionId,userId:actor.id,
      purpose:'scout_queue_admission',planHash:approval.planHash}),'confirmation');
    // The browser cannot attest to the public origin of a submitted capture.
    // Replay the fixed sources before opening the write transaction.
    if (actor.role==='manager' && (await P.binding(pool)).window) {
      need(typeof packet?.review?.candidateId==='string','candidate');
      const key=P.subjectKey(packet.review.candidateId);
      const current=await require('./scoutQueueReview').preview(pool,key,actor);
      need(current.plan.planHash===approval.planHash && current.packet &&
        hash(current.packet)===hash(packet),'source_changed');
      replayed=true;
    }
  }
  return transaction(pool, async db=>{
    if (!approval) await db.query('SET TRANSACTION READ ONLY');
    else await db.query("SELECT pg_advisory_xact_lock(hashtextextended('scout:10:queue-only:v1',0))");
    need(process.env.SCOUT_P0_QUEUE_ENABLED !== 'true','active');
    need(exact(packet,'review captures expiresAt operation') && packet.operation===operation,'operation');
    const {review,captures,expiresAt} = packet;
    const ctx = await P.binding(db);
    if (actor?.role==='manager') need(ctx.predecessorCycle && actor.id==='33','operator');
    const row = (await P.candidates(db,ctx,approval ? review.candidateId : null))
      .find(x=>x.row.id===review.candidateId)?.row;
    need(row,'candidate');
    const now = await clock(db);
    validateReview(row,review,now);
    if (ctx.window) {
      need(!approval || replayed,'source_changed');
      need(!Object.hasOwn(process.env,'SCOUT_P0_QUEUE_AUTHORITY') &&
        [undefined,'false'].includes(process.env.SCOUT_P0_QUEUE_ENABLED) &&
        ctx.window.release===process.env.RENDER_GIT_COMMIT && now<Date.parse(ctx.window.opensAt),'expired');
      require('./scoutQueueReview').assertAdmissible(row,review,expiresAt,ctx);
    }
    const {qualificationRow} = P.preliminary(row,ctx);
    const {records,evidence} = materialize(qualificationRow,review,captures,reviewPolicy(row,qualificationRow,ctx));
    const plan = {...ctx.keys,candidateId:row.id,queueHash:hash(row),release:process.env.RENDER_GIT_COMMIT,
      operation,expiresAt,review,evidenceHash:hash(records)};
    need(instant(expiresAt)>now && /^[0-9a-f]{40}$/.test(plan.release),'expiry');
    need(!await decisions.latestDecision(db,{tenantId:'10',candidateId:row.id}), 'admission_conflict');
    const summary = {...ctx.keys,candidateId:row.id,evidenceHash:plan.evidenceHash,
      sources:records.map(({body,metadata})=>({...body,...metadata})),applied:false,planHash:hash(plan),candidateHash:hash(row.id),evidenceCount:records.length,
      operation,release:plan.release,expiresAt,reviewHash:hash(review)};
    if (!approval) return summary;
    if (ctx.predecessorCycle) {
      need(actor.id==='33' && actor.role==='manager' && !Object.hasOwn(process.env,'SCOUT_P0_QUEUE_AUTHORITY'),'operator');
      require('./scoutQueueReview').assertAdmissible(row,review,expiresAt,ctx);
      await operator(db,actor.id,actor.role);
    }
    need(approval.planHash===summary.planHash,'approval');
    const approvedAt = new Date(now).toISOString(), approvedBy = actor.id;
    const admission = {...plan,planHash:summary.planHash,approvedBy,approvedAt,
      approvalRef:hash([summary.planHash,approvedBy,approvedAt])};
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
    await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
      VALUES($1,'10',$2,'scout_admission_approved',$3)`,
      [admission.approvalRef,plan.programId,receipt(admission,decision.id)]);
    await readCurrent(db,await P.binding(db),row);
    return {...summary,applied:true,decisionId:decision.id};
  });
}

module.exports = {substantiveEvidence,materialize,processAdmission,readCurrent,operation,operator,businessBinding,
  verifyStoredSources,verifyConsumedGrant};
