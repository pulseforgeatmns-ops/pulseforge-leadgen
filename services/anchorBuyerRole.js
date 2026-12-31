'use strict';
// A title supports contact research only. It cannot establish purchasing power,
// deliverability, consent, CRM admission or permission to send.
const norm=s=>String(s||'').normalize('NFKC').toLowerCase().replace(/[.,'’]/g,'')
  .replace(/&/g,' and ').replace(/[^a-z0-9]+/g,' ').trim().replace(/\s+/g,' ');
function normalize(title){
  const aliases={mgr:'manager',mgrs:'managers',dir:'director',ops:'operations',maint:'maintenance',
    bldg:'building',bldgs:'buildings',sr:'senior',supv:'supervisor',asst:'assistant',gm:'general manager'};
  return norm(title).split(' ').map(x=>Object.hasOwn(aliases,x)?aliases[x]:x).join(' ');
}
function classify(title){
  const t=normalize(title);
  const excluded=/\b(regional|former|retired|ex|previous|past|emeritus|interim|acting|intern|student|assistant to|aide|deputy to|candidate|vacant|seeking|trainee|volunteer|consultant|contractor|vendor sales|sales|marketing|communications|admissions|academic|athletic|athletics|program|development|human resources|hr|finance|medical|clinical|technology|software|it|digital|research|events|customer|account|security|transportation|fleet|kitchen|food|production|logistics|engineering|teacher|professor|patient|family|parent|recruiting|product|project|community|warehouse associate|technician|mechanic|receptionist|secretary|clerk|analyst|custodian|janitor|assistant for)\b/.test(t);
  const facilities=/\b(facilit(?:y|ies)|physical plant|building(?:s)? (?:and grounds|operations|services|maintenance|management)|plant operations|premises|property management|maintenance and grounds|custodial services|environmental services|housekeeping|janitorial services)\b/.test(t);
  const buying=/\b(procurement|purchasing|strategic sourcing|vendor management)\b/.test(t);
  const ops=/\b(operations|general manager|managing partner|owner|principal|superintendent|office manager|property manager|practice manager|business manager|school director|site director|center director|executive director|preschool director|school administrator)\b/.test(t);
  const responsibility=facilities?'facilities':buying?'purchasing':ops?'operations':null;
  const lead=/\b(manager|director|head|chief|vp|vice president|owner|managing partner|principal|superintendent|administrator)\b/.test(t);
  const support=/\b(supervisor|coordinator|buyer|purchasing agent|assistant|deputy|associate)\b/.test(t);
  const authority=support?'supporting':lead?'leadership':null;
  const qualified=!excluded&&!/\b(manager|director|supervisor|principal) (assistant|aide)\b/.test(t)&&!!responsibility&&(lead||support)&&
    (!support||lead||/\b(supervisor|buyer|purchasing agent)\b/.test(t)||((facilities||buying)&&/\bcoordinator\b/.test(t)));
  const classification=excluded?'disqualified':!qualified?'insufficient_authority':
    support?'qualified_purchasing_influencer':'qualified_decision_maker';
  return {normalized:t,responsibility,authority,classification,
    reason:excluded?'excluded or historical role':!responsibility?'no relevant function':
      !qualified?'authority not established':responsibility+' / '+authority,
    score:qualified?(support?0:10)+(facilities?4:buying?3:2):0};
}
function assess(job,p){
  const role=classify(p?.title);
  const aliases={
    'locations.carrabbas.com':["Carrabba's Italian Grill","Carrabba's"],
    'manchester.unh.edu':['UNH Manchester','UNH at Manchester','University of New Hampshire at Manchester'],
    'ameraware.net':['American Warehouse','American Warehouse Inc'],
    'sweetgingerthai.com':['Sweet Ginger Thai','Sweet Ginger Thai Restaurant']
  };
  const city=norm(job.city);
  const employer=[job.company,...(aliases[job.domain]||[])].some(s=>s&&
    [norm(s),norm(s)+' '+city+' nh',norm(s)+' '+city+' new hampshire'].includes(norm(p?.company)));
  const location=!!city&&norm(p?.location).replace(/ (?:us|usa|united states)$/,'').replace(/ \d{5}$/,'').replace(/ new hampshire$/,' nh')===city+' nh';
  const identity=typeof p?.name==='string'&&/^[\p{L}][\p{L}'’.-]{0,49} [\p{L}][\p{L}'’.-]{0,49}$/u.test(p.name)
    && typeof p.title==='string' && /^[\p{L} /&.,’'()–-]{2,100}$/u.test(p.title);
  const conflict=!employer||!location||!identity;
  return {...role,employer,location,identity,...(conflict?{score:0,classification:'conflicting_evidence',
    reason:!employer?'employer mismatch':!location?'location mismatch':'identity incomplete'}:{})};
}
function evaluate(job,people){
  const decisions=people.map(p=>assess(job,p));
  const high=Math.max(0,...decisions.map(x=>x.score));
  const top=people.filter((_,i)=>high>0&&decisions[i].score===high);
  const conflict=top.length>1 || (top.length===1&&people.some((p,i)=>p!==top[0] &&
    norm(p?.name)===norm(top[0].name)&&!decisions[i].score));
  return {decisions,conflict,person:top.length===1&&!conflict?{name:top[0].name,title:top[0].title}:null};
}
module.exports={classify,assess,evaluate};
