'use strict';
// These two official branch sites use their parent employer's mail domain.
const employerFor=d=>({'locations.carrabbas.com':'carrabbas.com','manchester.unh.edu':'unh.edu'}[d]||d);
const norm=s=>String(s||'').normalize('NFKC').toLowerCase().replace(/[.,'’]/g,'').replace(/\s+/g,' ').trim();
function sameCompany(job,s){
  const aliases={
    'locations.carrabbas.com':["Carrabba's Italian Grill","Carrabba's"],
    'manchester.unh.edu':['UNH Manchester','UNH at Manchester','University of New Hampshire at Manchester'],
    'ameraware.net':['American Warehouse','American Warehouse Inc'],
    'sweetgingerthai.com':['Sweet Ginger Thai','Sweet Ginger Thai Restaurant']
  };
  return [job.company,...(aliases[job.domain]||[])].some(name=>norm(s)===norm(name));
}
function rank(title){
  if(/\b(?:former|retired|sales|marketing|student|academic|athletic|assistant to|associate professor|program|medical|admissions|regional|development|technology|finance|hr|human resources|interim)\b/i.test(title))return 0;
  if(/\b(?:facilities|facility|physical plant|buildings and grounds|building services|procurement|purchasing)\b/i.test(title))return 4;
  if(/\b(?:owner|general manager|managing partner|operations)\b/i.test(title))return 3;
  if(/^(?:school |camp |center |executive |site |preschool )?(?:director|principal|administrator|office manager|business manager)$/i.test(title))return 2;
  return 0;
}
function select(job,people){
  const matches=people.filter(p=>sameCompany(job,p.company)&&rank(p.title)>0 &&
    typeof p.location==='string' && new RegExp('^'+job.city+',? (?:NH|New Hampshire)(?: [0-9]{5})?(?:, (?:US|USA|United States))?$','i').test(p.location.trim()));
  const best=Math.max(...matches.map(p=>rank(p.title)));
  const top=matches.filter(p=>rank(p.title)===best);
  if(!top.length || new Set(top.map(p=>norm(p.name))).size!==1)return null;
  return {name:top[0].name,title:top[0].title};
}
function address(job,person,out){
  const mail=typeof out?.email==='string'?out.email.toLowerCase().trim():'';
  if(typeof out?.verified!=='boolean' || mail.split('@').length!==2 ||
      mail.split('@')[1]!==job.employer || !/^[a-z0-9._-]+@/.test(mail) ||
      (out.employer!=null && (typeof out.employer!=='object'||Array.isArray(out.employer))) ||
      (out.employer?.domain && normDomain(out.employer.domain)!==job.employer) ||
      (out.employer?.name && !sameCompany(job,out.employer.name)) ||
      (out.name && norm(out.name)!==norm(person.name)))return null;
  const [first,last]=norm(person.name).split(' ');
  if(!first||!last||out.firstName&&norm(out.firstName)!==first||out.lastName&&norm(out.lastName)!==last)return null;
  const local=mail.split('@')[0];
  if(/^(?:info|sales|hello|director|facilities|office|admin|team|manager|service|contact|operations|hr|staff|general|help|support|reception|billing|admissions|jobs|events|mail|enquiries|marketing|noreply)(?:[._-]|$)/.test(local))return null;
  // Validate only the returned address. Never construct an address to try.
  const key=local.replace(/[._-]/g,'');
  const [a,b]=[first,last].map(x=>x.replace(/-/g,''));
  return [a+b,a[0]+b,a+b[0],b+a,b+a[0]].includes(key)?mail:null;
}
function normDomain(s){return String(s).toLowerCase().trim();}
function deliverable(raw,email){
  return raw?.status==='deliverable' && typeof raw.email==='string' && raw.email.trim().toLowerCase()===email &&
    !/accept.?all|catch.?all|role|disposable|unknown/i.test(String(raw.reason||'')) &&
    raw.domain?.acceptAll==='no' && raw.domain.disposable==='no' && raw.account?.role==='no';
}
module.exports={employerFor,select,address,deliverable};
