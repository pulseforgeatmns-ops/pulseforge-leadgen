'use strict';

const { hash, transaction } = require('./scoutBoundedAcquisitionBudget');
const { hash: ledgerHash, missionScope } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { GovernedOutboundStore, outboundProgramId } = require('./governedOutboundStore');
const { resolveTriggerEventTargeting, targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { missionCompatibleVerticals } = require('../utils/replenishmentVertical');
const { PLACES_UPPER_BOUND } = require('../utils/apiPricing');
const fresh = require('../utils/freshConfirmation');
const P = require('./scoutQueueRecoveryPolicy');
const W = require('./scoutQueueWindow');
const ledger = require('./scoutRecoveryLedger');
const bedford = require('./scoutBedfordWindow');
const { actor, targetingHash } = require('../config/scoutQueueSuccessor');

const prices = Object.freeze({ google_places:40000, ...W.prices });
const purposes = ['scout_autonomous_approve','scout_autonomous_revoke'];
const successorPurpose = 'scout_autonomous_successor_approve';
const verticalTerms = Object.freeze({
  property_manager:'commercial property management',commercial_office:'commercial office buildings',
  dealership:'automotive dealership',school:'private or public school',campus:'college campus',
  manufacturer:'manufacturing facility',warehouse:'warehouse distribution facility',restaurant:'restaurant',
});
const exact = (x, keys) => x && Object.keys(x).sort().join(' ') === keys.split(' ').sort().join(' ');
const hex = x => typeof x === 'string' && /^[a-f0-9]{64}$/.test(x);
const ref = x => typeof x === 'string' && /^[a-zA-Z0-9_.:-]{1,120}$/.test(x);
const isoTime = x => typeof x === 'string' && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{3})?Z$/.test(x) && Number.isFinite(Date.parse(x));
const need = (ok, reason) => P.requireGate(ok,'autonomous_'+reason);

function controls() {
  const e = process.env;
  need(e.RENDER_SERVICE_ID === 'srv-dbtgtp3bc2fs73f5ukr0' && /^[a-f0-9]{40}$/.test(e.RENDER_GIT_COMMIT) &&
    Object.entries(P.controls).every(([key,value]) => e[key] === value) &&
    [undefined,'false'].includes(e.SCOUT_P0_QUEUE_ENABLED) && !Object.hasOwn(e,'SCOUT_P0_QUEUE_AUTHORITY') &&
    !/^(1|true|yes|on)$/i.test((e.EMMETT_AUTOSEND_ENABLED || '').trim()),'controls');
  return e;
}

function currentAuthority() {
  const e = controls();
  need(e.SCOUT_P0_AUTONOMOUS_ENABLED === 'true' && hex(e.SCOUT_P0_AUTONOMOUS_AUTHORITY),'authority');
  return e.SCOUT_P0_AUTONOMOUS_AUTHORITY;
}

async function lock(db, exclusive = false) {
  await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))',[W.lock]);
  const fn = exclusive ? 'pg_advisory_xact_lock' : 'pg_advisory_xact_lock_shared';
  await db.query(`SELECT ${fn}(hashtextextended($1,0))`,[
    require('./anchorEmailQuarantine').RECOVERY_LOCK_KEY,
  ]);
}

async function readMission(db,id,locked) {
  return (await db.query("SELECT id,objective,target_segment,status,payload FROM acquisition_missions "+
    "WHERE tenant_id='10' AND client_id=10 AND id=$1"+(locked ? ' FOR SHARE' : ''),[id])).rows[0];
}

function checkSource(source) {
  const payload = source?.payload;
  const strategy = resolveTriggerEventTargeting(source);
  need(payload?.id === source?.id && String(payload?.tenantId) === '10' &&
    payload.structuredMission?.immutable === true && !payload.researchOnly &&
    !payload.structuredMission.researchOnly && !payload.planCancelled && !payload.revokedAt &&
    !payload.structuredMission.revokedAt && !payload.structuredMission.triggerEventResearchBudget?.revokedAt &&
    !/cancel|revok|paused|expired/i.test([source.status,payload.status].join(' ')) &&
    strategy && targetingStrategyHash(strategy) === targetingHash,'mission');
  return require('./maxOutboundControlLoop').sourceScope(source);
}

function quoteValid(quote,key,now,expires) {
  return exact(quote,'maxMicros reference verifiedAt validUntil') && quote.maxMicros === prices[key] &&
    ref(quote.reference) && isoTime(quote.verifiedAt) && isoTime(quote.validUntil) &&
    Date.parse(quote.verifiedAt) <= +now && Date.parse(quote.validUntil) >= Date.parse(expires);
}

async function successorOpening(db,budget,approvalRef,limits) {
  const extras=budget?.extraLifetimeRequests;
  need(exact(budget,'approvalRef extraLifetimeRequests') && ref(budget.approvalRef) &&
    budget.approvalRef!==approvalRef && exact(extras,'hunter bouncer') &&
    ledger.contactProviders.some(k=>extras[k]>0) && ledger.contactProviders.every(k=>
      Number.isInteger(extras[k]) && extras[k]>=0 && extras[k]<=ledger.maximumExtra[k]),'successor_budget');
  const used=await ledger.readLedger(db);
  need(!used.blocked,'accounting_uncertain');
  const reservedMicros=Number(used.cumulative);
  // Authorize only the increase needed for this mission, against current
  // lifetime usage. The same ledger remains the execution-time counter.
  need(ledger.contactProviders.every(k=>extras[k]===Math.max(0,used[k]+limits[k]-ledger.baseRequests)) &&
    reservedMicros+limits.maxMicros<=ledger.maximumCumulativeMicros,'successor_headroom');
  const previous=await db.query(`SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10'
    AND event_type='scout_autonomous_approved'
    AND payload#>>'{reviewed,successorBudget,approvalRef}'=$1 LIMIT 1`,[budget.approvalRef]);
  need(!previous.rowCount,'successor_approval_reused');
  return {hunter:used.hunter,bouncer:used.bouncer,reservedMicros};
}

async function requireSharedRequestLimits(db) {
  const {rowCount}=await db.query(`SELECT provider FROM api_spend_policies
    WHERE provider=ANY($1::text[]) AND paused=false
      AND daily_request_limit>=1 AND monthly_request_limit>=1`,[Object.keys(prices)]);
  need(rowCount===Object.keys(prices).length,'shared_request_policy');
}

async function handledSearches(db,sectors) {
  const {normalizePlacesQuery}=require('../utils/placesCostAttribution');
  const byQuery=new Map(sectors.map(s=>[normalizePlacesQuery(searchTerm(s)),s]));
  const {rows}=await db.query(`SELECT DISTINCT normalized_query FROM places_api_requests WHERE tenant_id=10
    AND endpoint IN ('search_text','text_search') AND cache_hit IS NOT TRUE
    AND normalized_query=ANY($1::text[])`,[[...byQuery.keys()]]);
  return rows.map(({normalized_query})=>byQuery.get(normalized_query));
}

async function proposal(db,input,now,locked,replacement=null) {
  const e = controls();
  const successor = Boolean(input && Object.hasOwn(input,'successorBudget'));
  const keys = 'tenantId parentMissionId start sectors limits prices approvalRef';
  need(exact(input,successor ? keys+' successorBudget' : keys) &&
    input.tenantId === '10' && ref(input.parentMissionId) && ref(input.approvalRef),'policy');
  const source = await readMission(db,input.parentMissionId,locked);
  const scope = checkSource(source);
  const schedule = replacement?.schedule || await W.schedule(db,input.start);
  need(+now < Date.parse(schedule.opensAt),'expired');
  const allowed = missionCompatibleVerticals({missionSegments:scope.eligibleSubsegments.length ? scope.eligibleSubsegments : [scope.segment]});
  need(Array.isArray(input.sectors) && input.sectors.length >= 1 && input.sectors.length <= 5 &&
    input.sectors.every(s=>exact(s,'city vertical') && typeof s.city==='string' &&
      scope.cities.some(city=>city.toLowerCase()===s.city.toLowerCase()) &&
      allowed.includes(s.vertical) && Object.hasOwn(verticalTerms,s.vertical)),'targeting');
  const queryKeys = input.sectors.map(x=>hash([x.city.toLowerCase(),x.vertical]));
  need(new Set(queryKeys).size === queryKeys.length,'targeting');
  const {limits} = input;
  need(exact(limits,'google_places hunter bouncer dailyMicros maxMicros') &&
    ['google_places','hunter','bouncer'].every(k=>Number.isInteger(limits[k]) && limits[k]>=1 && limits[k]<=5) &&
    input.sectors.length<=limits.google_places &&
    Number.isSafeInteger(limits.dailyMicros) && Number.isSafeInteger(limits.maxMicros) &&
    limits.dailyMicros>=Math.max(...Object.values(prices)) && limits.dailyMicros<=400000 &&
    limits.maxMicros>=limits.dailyMicros && limits.maxMicros<=ledger.maximumCumulativeMicros,'budget');
  need(prices.google_places >= PLACES_UPPER_BOUND.search_text * 1e6 && exact(input.prices,'google_places hunter bouncer') &&
    Object.keys(prices).every(k=>quoteValid(input.prices[k],k,now,schedule.expiresAt)),'pricing');
  await requireSharedRequestLimits(db);
  const openingLedger=successor ? await successorOpening(db,input.successorBudget,input.approvalRef,limits) : null;
  const searched=await handledSearches(db,input.sectors);
  const previouslySearched=input.sectors.filter(s=>searched.includes(s));
  need(previouslySearched.length<input.sectors.length,'discovery_previously_searched');
  const reviewed = {...input,version:successor ? 2 : 1,release:e.RENDER_GIT_COMMIT,targetingHash,
    parentHash:hash(source),schedule,...(replacement ? {replacement:replacement.binding} : {}),...(successor ? {openingLedger,previouslySearched} : {})};
  return {source,reviewed,id:hash(reviewed)};
}

function shadow(grant,source) {
  const missionId = 'mission_anchor_scout_autonomous_'+grant.id.slice(0,20);
  const base = {...source.payload};
  delete base.scoutWindow;
  const mission = {...base,id:missionId,tenantId:'10',clientId:10,objective:source.objective,
    targetSegment:source.target_segment,status:source.status,title:'Anchor Cleaning · Scout internal acquisition',
    createdBy:'operator_authorized_scout_autonomous',predecessorMissionId:source.id,createdAt:grant.approvedAt,
    updatedAt:grant.approvedAt,idempotencyKey:grant.id,scoutQueueOnly:true,outboundEligible:false,
    authorizationEvidence:{kind:'authenticated_mission_approval',actor,scope:'scout_autonomous',digest:grant.id}};
  const policy = {tenantId:'10',sourceMissionId:missionId,scoutQueueOnly:true,scoutAutonomous:grant.id,
    dailyCap:0,totalCap:0,preparationEnabled:false,sendingEnabled:false};
  const scopeHash = ledgerHash(missionScope(mission));
  return {mission,policy,scopeHash,programId:outboundProgramId(policy,scopeHash,actor)};
}

async function authorityEvent(db,id,type) {
  const result = await db.query(`SELECT program_id,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND id=$1 AND event_type=$2`,[hash([type,id]),type]);
  return result.rows[0] || null;
}

// Replace a single unused grant under the same exclusive lock as revocation.
// The environment still needs a separate binding to the new authority ID.
async function prepareBedford(db,input,now,locked) {
  need(input.replaceBedford===true && (exact(input,'replaceBedford opensAt') ||
    (!locked && exact(input,'replaceBedford'))),'bedford_input');
  const priorId=currentAuthority();
  const row=await authorityEvent(db,priorId,'scout_autonomous_approved');
  const usage=await ledger.readLedger(db,{authority:priorId});
  bedford.checkPrior(row,usage);
  const {reviewed:old}=await issuedScope(db,priorId,bedford.previous.release,locked);
  const claims=await db.query(`SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10'
    AND program_id=$1 AND event_type LIKE 'scout_autonomous_%'
    AND event_type<>'scout_autonomous_approved' LIMIT 1`,[row.program_id]);
  need(!claims.rowCount,'bedford_used');
  const schedule=bedford.calendar(now,input.opensAt);
  const binding={priorId,programId:row.program_id,digest:bedford.previous.digest};
  const {tenantId,parentMissionId,sectors,limits,prices}=old;
  const spec={tenantId,parentMissionId,sectors,limits,prices,start:schedule.days[0],
    approvalRef:bedford.reference};
  if(old.version===2) spec.successorBudget={...old.successorBudget,approvalRef:bedford.reference+'-budget'};
  const prepared=await proposal(db,spec,now,locked,{schedule,binding});
  need(prepared.reviewed.parentHash===old.parentHash && prepared.reviewed.version===old.version &&
    prepared.reviewed.release!==old.release,'bedford_scope');
  return prepared;
}
async function retireBedford(db,binding,receipt) {
  const retired=await db.query(`UPDATE acquisition_outbound_programs SET mode='revoked'
    WHERE tenant_id='10' AND id=$1 AND mode='shadow' RETURNING id`,[binding.programId]);
  need(retired.rowCount===1,'revocation_program');
  const type='scout_autonomous_revoked';
  await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    VALUES($1,'10',$2,$3,$4)`,[hash([type,binding.priorId]),binding.programId,type,
    {...receipt,id:binding.priorId,replacedBy:receipt.id}]);
}
// Read the actual outcome before offering the existing manager revocation.
// A hold, missing receipt, or unmatched debit must never look like success.
async function bedfordResult(db,id,locked) {
  const {reviewed,program}=await issuedScope(db,id,process.env.RENDER_GIT_COMMIT,locked);
  need(bedford.matches(reviewed),'bedford_scope');
  const {rows}=await db.query(`SELECT event_type,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND program_id=$1 AND event_type IN
      ('scout_autonomous_claim','scout_autonomous_outcome','scout_autonomous_handoff')`,[program.id]);
  const ofType=kind=>rows.filter(x=>x.event_type==='scout_autonomous_'+kind).map(x=>x.payload);
  const claims=ofType('claim'), outcomes=ofType('outcome'), handoffs=ofType('handoff');
  const result=outcomes[0];
  need(claims.length===1 && outcomes.length===1 && result.halted===false && result.fence &&
    rows.every(({payload:p})=>p.authority===id && p.fence===result.fence && p.programId===program.id &&
      p.release===reviewed.release && p.day===reviewed.start) &&
    handoffs.length===(result.reason==='verified_internal_handoff'?1:0),'bedford_receipts');
  const usage=await ledger.readLedger(db,{authority:id,day:reviewed.start});
  need(!usage.blocked && +usage.spent<=reviewed.limits.maxMicros && +usage.daily<=reviewed.limits.dailyMicros &&
    +usage.cumulative===240500+Number(usage.spent),'bedford_ledger');
  return {reason:result.reason,handoffs:handoffs.length,reservedMicros:Number(usage.spent)};
}
async function processApproval(pool,input,confirmed,manager,revoke = false) {
  input = structuredClone(input);
  need(manager?.id === actor && manager.role === 'manager' && manager.sessionId,'operator');
  return transaction(pool,async db=>{
    if (confirmed) await lock(db,true);
    else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const e = controls();
    const replacing=!revoke && input?.replaceBedford===true;
    if (!revoke && !replacing) need([undefined,'false'].includes(e.SCOUT_P0_AUTONOMOUS_ENABLED) &&
      !Object.hasOwn(e,'SCOUT_P0_AUTONOMOUS_AUTHORITY'),'install_controls');
    await require('./scoutQueueAdmission').operator(db,actor,'manager');
    const now = await require('./emmettExactCanary').containment(db);
    let prepared, id, programId, result;
    if (revoke) {
      if(exact(input,'closeBedford') && input.closeBedford===true) {
        id=currentAuthority();
        result=await bedfordResult(db,id,!!confirmed);
      } else {
        need(exact(input,'authorityId') && hex(input.authorityId),'revocation');
        id = input.authorityId;
      }
      const approval = await authorityEvent(db,id,'scout_autonomous_approved');
      need(approval && !await authorityEvent(db,id,'scout_autonomous_revoked'),'revocation');
      programId = approval.program_id;
    } else {
      prepared = replacing ? await prepareBedford(db,input,now,!!confirmed) : await proposal(db,input,now,!!confirmed);
      id = prepared.id;
      need(!await authorityEvent(db,id,'scout_autonomous_approved'),'approval_reused');
      // Only one live lease. This does not amend the retired fixed roster.
      const overlapping = await db.query(`SELECT 1 FROM acquisition_outbound_events a
        WHERE a.tenant_id='10' AND a.event_type='scout_autonomous_approved'
        AND ($3::text IS NULL OR (a.payload->>'id') IS DISTINCT FROM $3::text)
        AND (a.payload#>>'{reviewed,schedule,expiresAt}')::timestamptz>$1::timestamptz
        AND (a.payload#>>'{reviewed,schedule,opensAt}')::timestamptz<$2::timestamptz
        AND NOT EXISTS (SELECT 1 FROM acquisition_outbound_events r WHERE r.tenant_id=a.tenant_id
          AND r.event_type='scout_autonomous_revoked' AND r.payload->>'id'=a.payload->>'id') LIMIT 1`,
      [prepared.reviewed.schedule.opensAt,prepared.reviewed.schedule.expiresAt,prepared.reviewed.replacement?.priorId || null]);
      need(!overlapping.rowCount,'overlap');
      programId = shadow({id,approvedAt:now.toISOString()},prepared.source).programId;
    }
    const purpose = revoke ? purposes[1] : replacing ? 'scout_bedford_replace' : prepared.reviewed.version===2 ? successorPurpose : purposes[0];
    const planHash = hash([purpose,id,programId,e.RENDER_GIT_COMMIT,actor,...(result?[result]:[])]);
    const preview = {authorityId:id,programId,planHash,operation:purpose,...(result?{result}:{}),
      ...(prepared ? {policy:prepared.reviewed} : {}),applied:false};
    if (!confirmed) return preview;
    need(confirmed === planHash && await fresh.consume(db,{sessionId:manager.sessionId,userId:actor,purpose,planHash}),'confirmation');
    await require('./scoutQueueAdmission').operator(db,actor,'manager');
    const type = revoke ? 'scout_autonomous_revoked' : 'scout_autonomous_approved';
    const at = now.toISOString();
    let payload = {id,actor,planHash,approvedAt:at};
    if (!revoke) {
      if(replacing) await retireBedford(db,prepared.reviewed.replacement,payload);
      const {mission,policy,scopeHash} = shadow({id,approvedAt:at},prepared.source);
      need((await require('./insertAnchorMission')(db,mission)).rowCount === 1,'mission_conflict');
      const program = await new GovernedOutboundStore(db,'10').createProgram(policy,scopeHash,actor);
      need(program.id === programId && program.mode === 'shadow','program');
      payload = {...payload,reviewed:prepared.reviewed,missionId:mission.id};
    } else {
      // Retirement and its receipt commit together. Leaving the retired
      // program in shadow occupies the production one-live-program index and
      // prevents a separately approved successor from being installed.
      const retired=await db.query(`UPDATE acquisition_outbound_programs SET mode='revoked'
        WHERE tenant_id='10' AND id=$1 RETURNING id`,[programId]);
      need(retired.rowCount===1,'revocation_program');
    }
    await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
      VALUES($1,'10',$2,$3,$4)`,[hash([type,id]),programId,type,payload]);
    return {...preview,applied:true,missionId:payload.missionId};
  });
}

// A committed handoff needs the issued scope and its revocation status.
// Only live authorization checks the current worker, operator and clock.
async function issuedScope(db,id,release,locked) {
  const receipt = await authorityEvent(db,id,'scout_autonomous_approved');
  const grant = receipt?.payload;
  need(grant?.id === id && grant.actor === actor && hash(grant.reviewed) === id &&
    grant.reviewed.release === release &&
    !await authorityEvent(db,id,'scout_autonomous_revoked'),'approval');
  if (locked) await require('./scoutQueueAdmission').operator(db,actor,'manager');
  const { reviewed } = grant;
  const source = await readMission(db,reviewed.parentMissionId,locked);
  const scope = checkSource(source);
  need(reviewed.parentHash === hash(source),'source_changed');
  const expected = shadow(grant,source);
  const issued = await readMission(db,grant.missionId,locked);
  const store = new GovernedOutboundStore(db,'10');
  const program = await store.one("SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10' AND id=$1"+(locked ? " FOR SHARE" : ""),[receipt.program_id]);
  need(expected.programId === receipt.program_id && grant.missionId === expected.mission.id &&
    issued?.status === expected.mission.status && hash(issued.payload) === hash(expected.mission) &&
    program?.mode === 'shadow' && program.authorized_by === actor && program.source_mission_id === issued.id &&
    program.scope_hash === expected.scopeHash && program.policy_hash === ledgerHash(expected.policy) &&
    ledgerHash(program.policy) === program.policy_hash && (await store.program())?.id === program.id,'program');
  return {issued,store,program,scope,reviewed};
}

async function verifyHistoricalScope(db,handoff) {
  const {issued,program,reviewed}=await issuedScope(db,handoff.authority,handoff.release,false);
  need(issued.id===handoff.missionId && program.id===handoff.programId &&
    reviewed.approvalRef===handoff.approvalRef && reviewed.schedule.days.includes(handoff.day),'approval');
}

async function authorize(db,id) {
  need(currentAuthority() === id,'changed');
  const now = await require('./emmettExactCanary').containment(db);
  const {issued,store,program,scope,reviewed}=await issuedScope(db,id,process.env.RENDER_GIT_COMMIT,true);
  const day = (await db.query("SELECT to_char(t AT TIME ZONE 'America/New_York','YYYY-MM-DD HH24:MI') AS eastern FROM clock_timestamp() t")).rows[0].eastern;
  const [date,time] = day.split(' ');
  need(reviewed.schedule.days.includes(date) && (reviewed.replacement ? bedford.matches(reviewed) :
    time >= '17:00' && time < '17:15') &&
    +now>=Date.parse(reviewed.schedule.opensAt) && +now<Date.parse(reviewed.schedule.expiresAt) &&
    Object.values(reviewed.prices).every(q=>+now>=Date.parse(q.verifiedAt) && +now<Date.parse(q.validUntil)),'window');
  const cfg = await store.one('SELECT service_area FROM clients WHERE id=10 AND active IS TRUE');
  need(cfg,'tenant');
  return {store,program,source:issued,cfg,scope:{...scope,cities:[...new Set(reviewed.sectors.map(s=>s.city))]},
    verticals:[...new Set(reviewed.sectors.map(s=>s.vertical))],reviewed,now,date};
}

function searchTerm(sector) {
  return `${verticalTerms[sector.vertical]} in ${sector.city}, New Hampshire`;
}

// Scheduler hint only. Every claim and provider operation must still pass
// authorize() against the database clock and the live, unrevoked grant.
async function bedfordHint(db) {
  const id=currentAuthority();
  const row=await authorityEvent(db,id,'scout_autonomous_approved');
  const reviewed=row?.payload?.reviewed;
  return bedford.matches(reviewed) && reviewed.release===process.env.RENDER_GIT_COMMIT &&
    hash(reviewed)===id ? reviewed.schedule : null;
}
module.exports = {bedfordHint,currentAuthority,authorize,verifyHistoricalScope,lock,processApproval,prices,searchTerm,handledSearches,requireSharedRequestLimits};
