'use strict';
// A forecast only. No grant, provider or sending authority is created here.
const DAY=86400000;
const stages=[5,5,5,8,8,8,12,12,12,18,18,18,25,25,25,35,35,35,35,35];
const ramp=day=>stages[day-1]??50;
const localDay=(instant,zone)=>new Intl.DateTimeFormat('en-CA',{timeZone:zone,year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date(instant));
function check(ok,code){if(!ok)throw Object.assign(Error(code),{code});}
function int(n){return Number.isSafeInteger(n)&&n>=0;}
function date(day){check(/^\d{4}-\d{2}-\d{2}$/.test(day),'continuous_day');let t=Date.parse(day+'T00:00:00Z');check(Number.isFinite(t)&&new Date(t).toISOString().slice(0,10)===day,'continuous_day');return t;}
function forecast({now,scope,usage,followups=[],ready=[],verificationReady=0}){
  const current=Date.parse(now),end=Date.parse(scope.expiresAt),start=Date.parse(scope.startsAt);
  check(Number.isFinite(current)&&Number.isFinite(end)&&Number.isFinite(start)&&start<end&&
    scope.timeZone==='America/New_York'&&scope.startHour===9&&scope.endHour===17&&
    JSON.stringify(scope.weekdays)==='[1,2,3,4,5]'&&int(scope.dailyCap)&&scope.dailyCap<=50&&
    int(scope.totalCap)&&scope.totalCap<=879&&[usage.days,usage.today,usage.total,verificationReady].every(int),'continuous_scope');
  const today=localDay(current,scope.timeZone),first=localDay(Math.max(current,start),scope.timeZone),last=localDay(end,scope.timeZone);
  const windows=[];let remaining=Math.max(0,scope.totalCap-usage.total),index=0;
  const used=new Set(),clean=[];
  for(const row of ready){
    if(!row?.recipient||!row.company||!Number.isFinite(Date.parse(row.validUntil)))continue;
    const mail=row.recipient.toLowerCase();
    if(used.has(mail)||used.has('company:'+row.company))continue;
    used.add(mail);used.add('company:'+row.company);clean.push(row);
  }
  // Conservatively assume every forecast day could advance the ramp; this is
  // a planning target only. Actual dispatch still counts confirmed send days.
  for(let t=date(first);t<=date(last)&&windows.length<3;t+=DAY){
    const day=new Date(t).toISOString().slice(0,10),dow=new Date(t).getUTCDay();
    if(!scope.weekdays.includes(dow))continue;
    // The production window is local 09:00–17:00. Convert using the zone
    // offset for the date, including DST, instead of the host timezone.
    const ref=t+12*3600000;
    const parts=new Intl.DateTimeFormat('en-US',{timeZone:scope.timeZone,hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(new Date(ref));
    const offset=(12*60-Number(parts.find(x=>x.type==='hour').value)*60-Number(parts.find(x=>x.type==='minute').value))*60000;
    const opens=t+9*3600000+offset,closes=t+17*3600000+offset;
    const availableFrom=Math.max(opens,start,current),availableUntil=Math.min(closes,end);
    if(availableFrom>=availableUntil)continue;
    const stage=Math.min(scope.dailyCap,ramp(usage.days+1+index++));
    const spent=day===today?usage.today:0;
    const cap=Math.max(0,Math.min(stage-spent,remaining,day===today&&!usage.stop&&int(usage.remaining)?usage.remaining:stage));
    const eligible=followups.filter(f=>f.eligible===true&&typeof f.id==='string'&&f.day===day&&
      Date.parse(f.validUntil)>=availableFrom);
    const followupCount=Math.min(cap,new Set(eligible.map(f=>f.id)).size);
    let firstTouches=cap-followupCount,covered=0;
    for(let j=0;j<clean.length&&covered<firstTouches;){
      if(Date.parse(clean[j].validUntil)>=availableFrom){clean.splice(j,1);covered++;}
      else clean.splice(j,1);
    }
    windows.push({day,startsAt:new Date(availableFrom).toISOString(),endsAt:new Date(availableUntil).toISOString(),stage,capacity:cap,followups:followupCount,firstTouches,covered,shortage:firstTouches-covered});
    remaining-=cap;
  }
  const sum=k=>windows.reduce((n,w)=>n+w[k],0),shortage=sum('shortage'),target=sum('firstTouches'),covered=sum('covered');
  return {windows,target,covered,shortage,verificationReady,state:!shortage?'green':covered<(windows[0]?.firstTouches||0)?'red':'yellow'};
}
// Daily/rolling limits and confirmed *remaining* credits are independent.
// A reserved but unconfirmed request counts as consumed. No paid fallback.
const providerCaps=Object.freeze({exa:30,parallel:30,bouncer:30,monid_search:30,monid_enrich:30});
function allowance({provider,account,usage,now}){
  check(Object.hasOwn(providerCaps,provider)&&[usage.daily,usage.total,usage.minute].every(int),'continuous_provider');
  if(provider.startsWith('monid_'))return Math.max(0,Math.min(30-usage.daily,usage.minute>=3?0:30));
  if(!account||account.freeOnly!==true||account.noPaidOverage!==true||account.noAutoReload!==true||
     !Number.isFinite(+now)||!Number.isFinite(Date.parse(account.until))||!int(account.credits)||!Number.isFinite(Date.parse(account.confirmedAt))||
     Date.parse(account.confirmedAt)>now||now>=Date.parse(account.until)||Date.parse(account.until)>Date.parse(account.confirmedAt)+DAY)return 0;
  return Math.max(0,Math.min(providerCaps[provider]-usage.daily,account.credits-usage.total));
}
module.exports={forecast,allowance,localDay,ramp,providerCaps};
