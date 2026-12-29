'use strict';

// One non-renewable window. The append-only event ledger is the fence. A
// missing outcome (including process death) freezes subsequent slots. There
// is deliberately no takeover, retry, replacement or "clear pending" path.
const { randomUUID } = require('node:crypto');
const { AsyncLocalStorage } = require('node:async_hooks');
const { hash, transaction } = require('./scoutBoundedAcquisitionBudget');
const P = require('./scoutQueueRecoveryPolicy');
const { resolveFacilityBuyerContacts } = require('../utils/contactRoleMatching');
const { requireGate } = P;
const { withResearchBudgetScope } = require('./anchorTriggerEventResearchBudget');
const { reserveApiCall } = require('../utils/apiSpendControl');
const { assertResearchProviderAllowed } = require('../utils/anchorResearchProviderPause');
const { readPendingContactResolution } = require('./scoutFacilityBuyerEvidenceCompletion');
const scope = new AsyncLocalStorage();
const {budgetScope,lock,operations}=require('./scoutQueueWindow');
const ledger = require('./scoutRecoveryLedger');

function allows(provider,tenant) {
  const s = scope.getStore();
  if (tenant !== '10' || s?.open !== true || provider !== s.provider) return false;
  return s.driver.currentAuthority() === s.authority;
}
function isPromoting(row,db) {
  const s = scope.getStore();
  return allows('research','10') && s.db === db && s.row === row &&
    s.claim.authority === s.authority && s.claim.queueId === row.id &&
    s.qualificationRow.id === row.id && !!s.admissionId;
}

// Never accept a qualification override from promotion options. Only the
// transaction currently holding the admitted row may read this projection.
function promotionEvidence(row,db) {
  requireGate(isPromoting(row,db),'promotion_binding');
  return scope.getStore().qualificationRow;
}
async function inside(s,fn) {
  s.open = true;
  try { return await scope.run(s,fn); }
  finally { s.open = false; }
}

async function locked(pool,fn) {
  return transaction(pool,async db => {
    await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',[lock]);
    await db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))',
      [require('./anchorEmailQuarantine').RECOVERY_LOCK_KEY]);
    return fn(db);
  });
}

async function event(db, claim, type, data = {}) {
  const payload = { ...claim, ...data };
  const result = await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    VALUES($1,'10',$2,$3,$4) RETURNING id`, [hash([lock,type,claim.day]), claim.programId, 'scout_queue_'+type, payload]);
  requireGate(result.rowCount === 1,'receipt');
}
async function history(db,ctx) {
  const {rows} = await db.query(`SELECT c.payload AS claim, o.payload AS outcome,
      c.event_type='scout_queue_observation' AS observation
    FROM acquisition_outbound_events c LEFT JOIN acquisition_outbound_events o
    ON o.tenant_id=c.tenant_id AND o.program_id=c.program_id AND o.event_type='scout_queue_outcome' AND o.payload->>'fence'=c.payload->>'fence'
    WHERE c.tenant_id='10' AND c.event_type IN ('scout_queue_claim','scout_queue_observation') ORDER BY c.created_at`);
  // Only exclude windows whose full history has just been revalidated by
  // continuity(). Any foreign authority in this window is still a stop.
  return ctx?.window ? rows.filter(r=>!ctx.window.history.some(p=>
    p.programId===r.claim.programId && p.authority===r.claim.authority)) : rows;
}
async function claimDay(pool,a) {
  return locked(pool,async db => {
    const w = await P.windowAt(db,a);
    const ctx = await P.authorize(db,a);
    const prior = await history(db,ctx);
    requireGate(prior.every(r => r.claim.authority === a.id), 'authority_changed');
    const today = prior.find(r => r.claim.day === w.day);
    if (today) return today.observation ? {status:'observation_only'} : null;
    requireGate(prior.length < 5 && prior.every(r => r.claim.day < w.day &&
      (r.observation ? w.slot === null : r.outcome && !r.outcome.halted && r.claim.slot !== w.slot)), 'prior_hold');
    // An unassigned weekday is still observed, never a catch-up or a
    // replenishment cycle. Keep the authority fence even if a day was missed.
    if (w.slot === null) {
      await event(db,{...w,authority:a.id,programId:a.programId,missionId:a.missionId,release:a.release},
        'observation',{reason:'no_scheduled_candidate'});
      return {status:'observation_only'};
    }
    if (!prior.length) {
      const {proposal} = await P.inspect(db,{approved:a.slots});
      requireGate(proposal && proposal.binding === a.binding && hash(proposal.slots) === hash(a.slots),'manifest');
    }
    requireGate(process.env.BOUNCER_ENABLED === 'true' && process.env.BOUNCER_API_KEY?.trim(),'bouncer_unavailable');
    const match = (await P.candidates(db,ctx)).find(x => x.key === w.slot);
    requireGate(match,'slot');
    const claim = { ...w, authority:a.id, programId:a.programId, missionId:a.missionId,
      release:a.release, fence:randomUUID(), queueId:match.row.id };
    await P.windowAt(db,a);
    await event(db,claim,'claim');
    return claim;
  });
}

async function fence(db,a,claim,ctx) {
  const w = await P.windowAt(db,a);
  requireGate(w.day === claim.day && w.slot === claim.slot && P.authority().id === a.id,'expired');
  const rows = await history(db,ctx);
  requireGate(rows.length && rows.every(r => r.claim.authority === a.id &&
    (r.claim.fence === claim.fence ? !r.outcome && hash(r.claim) === hash(claim) :
      r.outcome && !r.outcome.halted)) && rows.at(-1).claim.fence === claim.fence,'fence');
}
async function refresh(db,a,claim,contact) {
  const ctx = await P.authorize(db,a);
  const [match] = await P.candidates(db,ctx,claim.queueId);
  requireGate(match && match.key === claim.slot,'candidate_changed');
  const details = await P.qualify(db,ctx,match.row,contact);
  requireGate(details.slot === claim.slot,'admission_changed');
  await fence(db,a,claim,ctx);
  return { ctx, row:match.row, ...details };
}

// Count every durable request, including a reserved or uncertain one. Use the
// upper bound, never a floating point sum of the eventual provider charges.
async function reserve(db, a, claim, contact, meta, provider) {
  const {ctx,row} = await refresh(db,a,claim,contact);
  requireGate(provider !== 'hunter' || !readPendingContactResolution(row.notes),'retained_contact');
  requireGate(meta.provider === provider && String(meta.tenantId) === '10' &&
    meta.operation === operations[provider] &&
    P.limits[provider] === 1 && (provider === 'hunter' ? !contact : !!contact?.email),'provider');
  assertResearchProviderAllowed(provider,'10');
  const micros = a.prices[provider].maxMicros;
  const r = await ledger.readLedger(db,{provider,day:claim.day});
  requireGate(r.blocked === 0 && r[provider] < ledger.baseRequests && r.today === 0,'request_limit');
  const dayLimit = Math.min(400000,Math.floor(ctx.mission.limits.cycleUsd * 1000000));
  const aggregateLimit = ctx.predecessorCycle ? Math.min(2000000,a.slots.length*400000) : 2000000;
  requireGate(Number(r.cumulative)+micros <= aggregateLimit && Number(r.daily)+micros <= dayLimit,'spend_limit');
  const usage = { budgetScope,cycleId:claim.fence,targetingHash:ctx.mission.targetingHash,
    day:claim.day,slot:claim.slot,authority:a.id,priceReference:a.prices[provider].reference };
  const id = await reserveApiCall({...meta, missionId:a.missionId, usage, estimatedUsd:micros/1000000,
    requireRequestLimits:true, pricingBasis:'verified_request_upper_bound'}, {client:db,existingSchemaOnly:true});
  await fence(db,a,claim,ctx);
  return {id,usage};
}

// Only the two concrete metered transports below can enter this scope.
// The native spend helpers tolerate settlement failures. Require a confirmed
// durable settlement here before dispatching another step or promoting.
const fixed = {
  currentAuthority: () => P.authority().id,
  refresh, fence, reserve, event,
  async confirm(db,a,claim,row,admissionId,decisionId,qualificationRow) {
    const current = await P.authorize(db,a);
    const last = await require('./scoutQueueAdmission').readCurrent(db,current,row,decisionId);
    requireGate(hash(P.preliminary(row,current).qualificationRow)===hash(qualificationRow),'source_changed');
    requireGate(last.slot===claim.slot && last.id===admissionId,'admission_changed');
  },
};

async function paid(pool,a,claim,provider,contact,send,driver=fixed) {
  let reservation;
  const meter = {
    authorization:{tenantId:'10',limits:{contactEnrichment:P.limits}},
    isContactEnrichmentBlocked: name => name !== provider,
    async admitAndReserve(meta) {
      requireGate(!reservation,'retry');
      reservation = await locked(pool, db => driver.reserve(db,a,claim,contact,meta,provider));
      // The reservation commits before any transport. Recheck after waiting
      // on the provider policy lock, without leaving an open transaction.
      await locked(pool,async db => {
        const {ctx,checkReviews}=await driver.refresh(db,a,claim,contact);
        const {rowCount} = await db.query(`SELECT id FROM api_usage_events u
          JOIN api_spend_policies p USING(provider)
          WHERE u.id=$1 AND u.status='reserved' AND u.tenant_id=10 AND u.provider=$2
            AND p.paused=false AND u.usage->>'cycleId'=$3`,[reservation.id,provider,claim.fence]);
        requireGate(rowCount === 1,'reservation');
        await driver.fence(db,a,claim,ctx);
        if(driver!==fixed && claim.queueId) await checkReviews();
      });
      return reservation.id;
    },
    pool,
    ownsReservation: id => reservation != null && id === reservation.id,
    scopedOutcome(id,outcome) {
      requireGate(id === reservation?.id,'reservation');
      return {...outcome,usage:reservation.usage};
    },
  };
  const result = await inside({provider,authority:a.id,driver}, () => withResearchBudgetScope(meter,send));
  const settled = await pool.query(`SELECT id FROM api_usage_events
    WHERE id=$1 AND tenant_id=10 AND provider=$2 AND status='ok' AND usage->>'cycleId'=$3`,
    [reservation?.id,provider,claim.fence]);
  requireGate(settled.rowCount === 1,'unsettled');
  return result;
}

async function contactFor(pool,a,claim,resolution,driver) {
  const { row, domain } = await locked(pool,db => driver.refresh(db,a,claim));
  const retained = readPendingContactResolution(row.notes);
  if (retained) {
    resolution.source = 'retained';
    return retained;
  }
  const api_key = process.env.HUNTER_API_KEY;
  requireGate(api_key?.trim(),'hunter_unavailable');
  resolution.source = 'hunter';
  const response = await paid(pool,a,claim,'hunter',null,() =>
    require('../utils/hunterSpend').meteredHunterDomainSearch({
      params:{domain,api_key,limit:10}, timeout:8000, tenantId:'10',agentName:'scout',
      axiosImpl: {get:(url,opts) => require('axios').get(url,{...opts,maxRedirects:0})},
    }),driver);
  const emails = response?.data?.data?.emails;
  requireGate(Array.isArray(emails),'hunter_response');
  const {selected,stats} = resolveFacilityBuyerContacts(emails,{domain,vertical:row.vertical});
  resolution.hunter = stats;
  return selected && { ...selected, source:['hunter'] };
}

async function verify(pool,a,claim,contact,resolution,progress,driver) {
  const apiKey = process.env.BOUNCER_API_KEY;
  requireGate(process.env.BOUNCER_ENABLED === 'true' && apiKey?.trim(),'bouncer_unavailable');
  const start = Date.now();
  const {raw} = await paid(pool,a,claim,'bouncer',contact,() =>
    require('../utils/bouncerSpend').meteredBouncerEmailVerify({
      tenantId:'10',email:contact.email,apiKey,signal:AbortSignal.timeout(5000),
      fetchImpl:(url,opts) => {
        resolution.verification = 'unconfirmed';
        return fetch(url,{...opts,redirect:'error'});
      },
    }),driver);
  const result = require('../utils/emailVerifier').mapBouncerResponse(raw);
  // Retain only the address-bound verifier proof, never arbitrary response fields.
  const proof = {status:result.status === 'unknown' ? 'unknown' : String(raw.status).trim().toLowerCase()};
  if (raw?.email != null) {
    requireGate(typeof raw.email === 'string' && raw.email.trim().toLowerCase() === contact.email.trim().toLowerCase(),
      'verification_recipient');
    proof.email = raw.email.trim().toLowerCase();
  }
  if (result.status === 'catchall') proof.reason = result.reason;
  resolution.verification = result.status;
  progress.stage = 'verification_audit';
  await pool.query(`INSERT INTO verifier_call_log(vendor,email,status,response_payload,duration_ms)
    VALUES('bouncer',$1,$2,$3,$4)`,[contact.email,result.status,proof,Date.now()-start]);
  requireGate(result.status !== 'unknown','verification_unknown');
  if (!result.valid) return null;
  return {emailVerified:true,emailVerificationMethod:'bouncer',emailStatus:result.status,
    verifiedAt:new Date(),verifierCheckedAt:new Date(),doNotContact:false,verifierResponse:proof};
}

async function outcome(db,claim,contactResolution,reason,halted = false,receipts = {},driver=fixed) {
  const n = reason === 'verified_internal_handoff' ? 1 : 0;
  const status = halted ? 'blocked' : n ? 'replenished' : reason === 'scope_exhausted' ? 'scope_exhausted' : 'zero_yield';
  await driver.event(db,claim,'outcome',{reason,halted,contactResolution,...receipts,netCleanInventoryDelta:n,newPromotions:n,
    replenishment:{status,reason,newQualifiedInventory:n,newQueueAdmissions:0}});
  return {status,reason};
}

async function promote(db,a,claim,contact,verification,resolution,progress,driver) {
  progress.stage = 'promotion_precheck';
  const {ctx,row,evaluation,admissionId,qualificationRow,admittedAt,checkReviews} = await driver.refresh(db,a,claim,contact);
  const control = require('./maxOutboundControlLoop');
  const inventory = () => control.loadCleanInventory(db,ctx.store,ctx.source,10,ctx.program.policy);
  const before = await inventory();
  await driver.fence(db,a,claim,ctx);
  // A query-only adapter keeps canonical company creation and all subsequent
  // writes on this exact transaction. No nested pool checkout or contact chain.
  const tx = Object.freeze({query:db.query.bind(db)});
  const promotion = {provider:'research',authority:a.id,driver,db:tx,claim,admissionId,
    row:Object.freeze(row),qualificationRow:Object.freeze(qualificationRow)};
  if(driver!==fixed) await checkReviews();
  progress.stage = 'canonical_persistence';
  const result = await inside(promotion, () =>
    require('../scripts/promoteUnenriched').promoteRecord(row,{db:tx,loadClientConfig:async()=>ctx.cfg,
      enrich:async()=>contact,verify:async email=>{
        requireGate(email === contact.email,'address_changed');
        return verification;
      }}));
  requireGate(result.promoted && !result.recovered && result.emailVerified,'promotion');
  const prospectId = String(result.prospectId);
  const crm = (await db.query('SELECT * FROM prospects WHERE client_id=10 AND id=$1',[prospectId])).rows[0];
  requireGate(crm && crm.email === contact.email,'recipient');
  progress.stage = 'outreach_hold';
  await require('../utils/anchorOutreachReview').assertAnchorOutreachReviewCleared(db,prospectId,10,{lock:true});
  const ids = {tenantId:'10',candidateId:String(row.id),prospectId,companyId:String(crm.company_id),
    missionId:a.missionId,programId:a.programId};
  progress.stage = 'qualification_persistence';
  const decision = await require('./acquisitionCandidateDecision').persistDecision(db,{
    ...ids, disposition:evaluation.disposition, ...evaluation.record,
    // Automatic admission and promotion can share a clock millisecond.
    // The promoted decision must sort strictly after its own admission.
    ...(admittedAt ? {decidedAt:new Date(Math.max(Date.now(),+admittedAt+1)).toISOString()} : {}),
  });
  // The handoff does not exist yet. Bind the freshly inserted row here
  // instead of exposing a caller-supplied subject on the public read path.
  const recorded = await require('./acquisitionCandidateDecision').latestDecision(db,ids);
  requireGate(decision.persisted && recorded?.id === decision.id && recorded.disposition === 'pursue' &&
    recorded.record_hash === decision.recordHash && recorded.prospect_id === prospectId &&
    recorded.company_id === ids.companyId && recorded.mission_id === ids.missionId && recorded.program_id === ids.programId &&
    String(qualificationRow.id) === ids.candidateId && qualificationRow.client_id === 10 &&
    require('./acquisitionFacilityBuyerQualification').evaluateRecordedQualification(recorded,'10',qualificationRow).ok,
    'decision');
  progress.stage = 'inventory_reconciliation';
  const after = await inventory();
  requireGate(after.clean.length === before.clean.length+1 &&
    after.clean.some(x=>x.prospectId === prospectId),'not_clean');
  progress.stage = 'internal_handoff';
  const receipts = {prospectId,companyId:ids.companyId,decisionId:decision.id,admissionId};
  await driver.event(db,claim,'promotion',receipts);
  await driver.event(db,claim,'handoff',{...receipts,destination:'clean_inventory',approvalRef:a.approvalRef});
  await driver.confirm(db,a,claim,row,admissionId,decision.id,qualificationRow);
  await driver.fence(db,a,claim,ctx);
  const success=await outcome(db,claim,resolution,'verified_internal_handoff',false,receipts,driver);
  // Order only the final decision, after all provider I/O. A review
  // that won must be visible in a fresh snapshot. Otherwise the writer
  // waits until COMMIT or ROLLBACK of this entire provisional outcome.
  if(driver!==fixed) await checkReviews(true);
  else await require('./scoutReviewOrdering').confirmQueue(db,row,claim.slot);
  return success;
}

function failureDetails(stage, err) {
  // PostgreSQL's DETAIL, MESSAGE, and WHERE can contain full prospect rows,
  // addresses or SQL arguments. Record only an enumerated stage and SQLSTATE.
  const state = /^[0-9A-Z]{5}$/.test(err.code || '') ? err.code : null;
  const code = err.code === 'outreach_review_required' ? err.code : null;
  return {stage, sqlState:state, ...(code ? {code} : {}),...(err.sourceFailure ? {source:err.sourceFailure} : {})};
}

async function runScheduled(pool) {
  const a = P.authority();
  const claim = await claimDay(pool,a);
  if (!claim) return {status:'already_claimed'};
  if (claim.status === 'observation_only') return claim;
  return runClaim(pool,a,claim,fixed);
}

async function runAutonomousScheduled(pool) {
  const driver = require('./scoutAutonomousCycle');
  const a = await driver.authority(pool);
  const claim = await driver.claimDay(pool,a);
  return claim ? runClaim(pool,a,claim,driver) : {status:'already_claimed'};
}

async function runClaim(pool,a,original,driver) {
  // A missing provider response and a deliberate zero-yield remain distinct.
  const resolution = {source:null,hunter:null,verification:'not_attempted'};
  const progress = {stage:driver === fixed ? 'contact_resolution' : 'discovery'};
  let claim = original;
  try {
    if (driver !== fixed) {
      const selected = await driver.select(pool,a,claim,(provider,send) =>
        paid(pool,a,claim,provider,null,send,driver));
      if (!selected.queueId) return locked(pool,async db => {
        await driver.fence(db,a,claim);
        return outcome(db,claim,resolution,selected.reason,false,{},driver);
      });
      claim = selected;
    }
    progress.stage = 'contact_resolution';
    const contact = await contactFor(pool,a,claim,resolution,driver);
    progress.stage = 'verification';
    let verification;
    try {
      verification = contact && await verify(pool,a,claim,contact,resolution,progress,driver);
    } catch (err) {
      if (driver !== fixed && driver.contactRejected(err)) return locked(pool,async db => {
        await driver.refresh(db,a,claim);
        return outcome(db,claim,resolution,'contact_ineligible',false,{},driver);
      });
      throw err;
    }
    progress.stage = 'outcome_persistence';
    return await locked(pool,async db => {
      if (verification) return promote(db,a,claim,contact,verification,resolution,progress,driver);
      await driver.refresh(db,a,claim,contact);
      return outcome(db,claim,resolution,contact ? 'email_not_verified' : 'email_unresolved',false,{},driver);
    });
  } catch (err) {
    const budget = driver !== fixed && driver.budgetRejected(err);
    const reason = budget ? 'budget_exhausted' : err.code?.startsWith('scout_queue_') ? err.code : 'execution_failed';
    // An ambiguous commit remains an open fence and is never replayed.
    if (err.code !== 'bounded_commit_uncertain') await locked(pool,async db => {
      const open = driver === fixed
        ? (await history(db)).some(r => r.claim.fence === claim.fence && !r.outcome)
        : await driver.unfinished(db,original);
      if (open) await outcome(db,claim,resolution,reason,!budget,{failure:failureDetails(progress.stage,err)},driver);
    });
    if (budget) return {status:'zero_yield',reason};
    throw err;
  }
}
module.exports = { runScheduled, runAutonomousScheduled, allows, isPromoting, promotionEvidence };
