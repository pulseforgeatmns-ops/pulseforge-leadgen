'use strict';
const { hash, clock, windowReason } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { DIGEST, need, ramp, planNext, preview } = require('./anchorV3');
const DAY=86400000;

// Make an exact review proposal. No environment changes and no implicit
// conversion of the first-message grant into a continuous authorization.
function proposal({program, source, startsAt, expiresAt, dailyCap, totalCap, minimumSpacing, operatorId}) {
  const p=program?.policy;
  const first=Date.parse(startsAt),last=Date.parse(expiresAt);
  need(p?.tenantId==='10' && program.tenant_id==='10' && p.anchorV3===DIGEST
    && hash(p)===program.policy_hash && program.id && program.mode==='active'
    && program.source_mission_id===source?.id && source.id===p.sourceMissionId
    && source.tenantId==='10' && source.structuredMission?.anchorV3===DIGEST
    && source.structuredMission.immutable && !source.planCancelled
    && operatorId && p.senderEmail && p.inboxIntegrationId, 'anchor_ramp_scope');
  need(Number.isSafeInteger(dailyCap) && dailyCap>0 && dailyCap<=50 &&
    Number.isSafeInteger(totalCap) && totalCap>=dailyCap && totalCap<=879
    && Number.isSafeInteger(minimumSpacing) && minimumSpacing>=9 && minimumSpacing<=240
    && first<last && last-first<=30*DAY,'anchor_ramp_bounds');
  const scope={tenantId:'10',catalog:DIGEST,prior:program.id,priorHash:program.policy_hash,
    priorScope:program.scope_hash,missionId:source.id,operatorId:String(operatorId),
    sender:p.senderEmail,inbox:p.inboxIntegrationId,startsAt,expiresAt,dailyCap,totalCap,
    minimumSpacing,weekdays:[1,2,3,4,5],startHour:9,endHour:17,timeZone:'America/New_York',
    maxSequenceStep:4,monid:{price:0,minute:3,day:30},bouncerCredits:0};
  return {scope,reviewHash:hash(scope)};
}
function capacity(scope,usage,now) {
  need(scope?.tenantId==='10' && scope.catalog===DIGEST && Number.isFinite(+now)
    && [usage.days,usage.today,usage.total,usage.safeRemaining].every(v=>Number.isSafeInteger(v)&&v>=0)
    && usage.incident===false && usage.uncertain===false,'anchor_ramp_hold');
  const stage=Math.min(ramp(usage.days+1),scope.dailyCap);
  const spacing=Math.max(scope.minimumSpacing,Math.floor(480/stage));
  const stop=windowReason(scope,now,true);
  const last=usage.lastAttempt==null ? null : Date.parse(usage.lastAttempt);
  need(last===null || Number.isFinite(last),'anchor_spacing_unknown');
  const slots=require('./governedOutboundRefill').remainingScheduleSlots({
    now,lastSendAt:usage.lastAttempt,minSpacingMinutes:spacing,
    allowedSendWindow:{startHour:9,endHour:17,timezone:scope.timeZone}});
  const remaining=stop ? 0 : Math.max(0,Math.min(stage-usage.today,scope.totalCap-usage.total,usage.safeRemaining,slots));
  return {day:clock(now).day,stage,spacing,remaining,stop:stop||null,
    due:remaining>0 && (last===null || +now-last>=spacing*60000)};
}
async function usage(db,scope,now,safeRemaining) {
  // A change of mission cannot increase the budget. Count attempts on every
  // Anchor program in the window, and include the predecessor for ramp days.
  const recovery=require('./anchorEmailRecoveryIntegration');
  const isolated=await recovery.uncertaintyState(db,'10',{programId:scope.prior});
  const {rows:[r]}=await db.query(`WITH attempts AS (
    SELECT e.local_day,e.program_id,i.attempted_at,i.status,i.provider_message_id,false followup
      FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e ON i.envelope_id=e.id
      WHERE i.tenant_id='10' AND e.tenant_id='10' AND i.attempted_at IS NOT NULL
    UNION ALL SELECT local_day,program_id,attempted_at,status,provider_message_id,true
      FROM public.anchor_v3_followups WHERE tenant_id='10')
    SELECT count(*) FILTER(WHERE local_day=$1::date)::int AS today,
    count(*) FILTER(WHERE attempted_at>=$2::timestamptz)::int AS total,
    count(DISTINCT local_day) FILTER(WHERE local_day<$1::date AND status='sent'
      AND provider_message_id IS NOT NULL AND (program_id=$3 OR attempted_at>=$2::timestamptz))::int AS days,
    max(attempted_at) AS last,
    count(*) FILTER(WHERE NOT followup AND status IN ('attempted','uncertain'))::int AS uncertain,
    count(*) FILTER(WHERE followup AND status IN ('attempted','uncertain'))::int AS unresolved,
    EXISTS(SELECT 1 FROM email_events WHERE client_id=10 AND event_at>=LEAST($2::timestamptz,
      (SELECT authorized_at FROM acquisition_outbound_programs WHERE tenant_id='10' AND id=$3))
      AND lower(regexp_replace(event_type,'[^A-Za-z]','','g')) IN ('hardbounce','spam','complaint','spamcomplaint')) incident
    FROM attempts`,[clock(now).day,scope.startsAt,scope.prior]);
  const result=capacity(scope,{...r,safeRemaining,lastAttempt:r.last?.toISOString(),
    uncertain:r.unresolved!==0 || recovery.blockingUncertainty(isolated||r)!==0},now);
  return {...result,today:r.today,total:r.total,days:r.days};
}
function planDay({book,rows,limit,now}) {
  need(Number.isSafeInteger(limit)&&limit>=0&&limit<=50,'anchor_day_bounds');
  const selection=[],held=[],recipients=new Set(),companies=new Set();
  for(const row of rows){
    const e=row.enrollment;
    try {
      need(e.companyId && e.prospectId && e.recipient && e.clear===true,'anchor_identity_hold');
      const next=planNext(book,e,row.receipts,now);
      if(!['review','followup_held'].includes(next.status)){
        held.push({id:e.candidateId,reason:next.status,due:next.due});continue;
      }
      const message=preview(book,e.series,next.step,row.fields);
      selection.push({candidateId:e.candidateId,companyId:e.companyId,prospectId:e.prospectId,
        email:e.recipient.toLowerCase(),decisionHash:e.decisionHash,series:e.series,step:next.step,
        due:next.due||clock(now).day,message,inReplyTo:next.inReplyTo||null,references:next.references||[]});
    } catch(error){held.push({id:e?.candidateId,reason:error.code||'review_required'});}
  }
  selection.sort((a,b)=>Number(b.step>1)-Number(a.step>1)||a.due.localeCompare(b.due)
    ||String(a.candidateId).localeCompare(String(b.candidateId)));
  const entries=[];
  for(const entry of selection){
    if(recipients.has(entry.email)||companies.has(entry.companyId)||entries.length>=limit){
      held.push({id:entry.candidateId,reason:entries.length>=limit?'capacity':'duplicate'});continue;
    }
    entries.push(entry);recipients.add(entry.email);companies.add(entry.companyId);
  }
  return {entries,held,manifestHash:hash(entries)};
}
module.exports={proposal,capacity,usage,planDay};
