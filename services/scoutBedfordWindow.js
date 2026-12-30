'use strict';

// One replacement for the unused Bedford grant. Client input never selects
// the tenant, predecessor, sector, source, prices or allowance.
const {hash}=require('./scoutBoundedAcquisitionBudget');
const {requireGate}=require('./scoutQueueRecoveryPolicy');
const previous=Object.freeze({
  release:'f5d0d72d89a9e3ee35f6e83b77f5084ce6d26cf4',
  programId:'outbound_ab00bc07355667614fe95e84',
  approvalRef:'SCOUT-026U-Bedford-1374-f5d0d72d-20261230',
  digest:'8fad11b916eccdb31ff8de90dacb8a41e928aad9e652a8f4827a8e815514f3dc'
});
const reference='SCOUT-026U-Bedford-1374-single';
const duration=15*60*1000;
const need=ok=>requireGate(ok,'autonomous_bedford');
const eastern=new Intl.DateTimeFormat('sv-SE',{timeZone:'America/New_York',year:'numeric',month:'2-digit',day:'2-digit'});
function calendar(now,opensAt) {
  const start=opensAt===undefined ? +now+120000 : Date.parse(opensAt);
  need(Number.isFinite(start) && start>+now && start<=+now+120000 &&
    (opensAt===undefined || opensAt===new Date(start).toISOString()));
  const end=start+duration, date=eastern.format(start);
  need(date===eastern.format(end-1) && ['2026-12-29','2026-12-30'].includes(date) &&
    end<=Date.parse('2026-12-30T22:00:00Z'));
  return {days:[date],opensAt:new Date(start).toISOString(),expiresAt:new Date(end).toISOString()};
}
function matches(reviewed) {
  return reviewed?.replacement?.programId===previous.programId &&
    reviewed.approvalRef===reference && reviewed.replacement.digest===previous.digest &&
    reviewed.schedule?.days?.length===1 &&
    Date.parse(reviewed.schedule.expiresAt)-Date.parse(reviewed.schedule.opensAt)===duration;
}
function checkPrior(row,usage) {
  const grant=row?.payload, old=grant?.reviewed;
  need(row?.program_id===previous.programId && old?.release===previous.release &&
    old.approvalRef===previous.approvalRef && [grant.planHash,grant.id].includes(previous.digest) &&
    grant.id===hash(old) && old.tenantId==='10' && old.start==='2026-12-30' &&
    old.sectors.length===1 && old.sectors[0].city.toLowerCase()==='bedford' &&
    old.sectors[0].vertical==='commercial_office' &&
    hash(old.limits)===hash({google_places:1,hunter:2,bouncer:2,dailyMicros:71500,maxMicros:103000}) &&
    !usage.blocked && Number(usage.spent)===0 && Number(usage.cumulative)===240500);
}
function active(schedule,now) {
  return !!schedule && +now>=Date.parse(schedule.opensAt) && +now<Date.parse(schedule.expiresAt);
}
module.exports={calendar,previous,reference,checkPrior,active,matches};
