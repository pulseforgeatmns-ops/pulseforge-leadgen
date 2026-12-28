'use strict';

// Claims are evaluated before truncation or assignment of an evidence kind.
// A schedule describes access, a project describes intent, and neither is
// evidence of operating a site. A contrary fact anywhere still vetoes use.
// In a compound noun such as "office facilities", identify the head
// before evaluating what follows. "Office software" is not a physical site.
const site=/\b(?:(?:office|plant|warehouse) )?(?:facilit(?:y|ies)|plants?|factories|factory|warehouses?|offices?|worksites?|sites?|premises|distribution cent(?:er|re)s?)\b/i;
const procurement=/\b(?:janitorial|cleaning|procure\w*|purchas\w*|vendor\w*|contracts?|rfps?|bids?|outsourc\w*|buy(?:er|ing)?|authority|facilities (?:director|manager|team))\b/i;
const activity=/\b(?:operat\w*|manufactur\w*|distribution|maintenance|production)\b/i;
const denial=/\b(?:not|no|none|zero|never|neither|without|lack(?:s|ed|ing)?|absen(?:t|ce)|unavailable|unable|unauthori[sz]ed|cannot|formerly|former|used to|ceas(?:e|ed|ing)|discontinued|stopped|nothing)\b|n['’]t\b/i;
const terminal=/\b(?:permanent(?:ly)? (?:clos(?:ed|ure|ing)|shut(?:ting)? down)|(?:closed|shut down) (?:permanently|for good)|out of business|ceased (?:all )?operations|demoli(?:shed|tion)|razed|dismantled|decommissioned|vacated)\b/i;
const planned=/\b(?:will|would|could|might|may (?:operate|open|run|be)|intend\w*|plan(?:s|ned|ning)?|proposed|future|upcoming|expect\w*|scheduled|projected|opening soon|set to|going to|under construction|to be built|hopes? to|aims? to)\b/i;
const frequency=/\b(?:week(?:end|day)s?|(?:mon|tues|wednes|thurs|fri|satur|sun)days?|holidays?|daily|nightly|overnight|after hours|until|temporar(?:y|ily)|for (?:repairs|maintenance|renovations)|to (?:the )?(?:public|visitors)|\d+(?::\d\d)?\s*[ap]\.?m\.?)\b/i;
const visiting=/\b(?:appointments?|tours?|reservations?|visits?|visitors?|visiting|admission|entry|access)\b/i;
const hours=/\b(?:open|closed|closes?|closure|shut down|hours|unavailable)\b/i;
const accessSubject=/^(?:we(?: are|['’]re)? (?:temporarily |currently )?(?:open|closed|shut|require|welcome|allow)|(?:our|the|an?|no|all) (?:(?:manufacturing|production|main|front|business|visitor|facility|plant|office) )?(?:facilit(?:y|ies)|office|plant|factory|warehouse|site|hours|appointments?|tours?|reservations?|visits?|visitors?|public|entrance|access)|visitors?|visits?|appointments?|tours?|office|facility|plant|open|closed|temporarily)\b/i;
// Split at real sentence boundaries without breaking measurements into
// independent facts. The returned slices retain the source punctuation.
function sentences(text) {
  const input=String(text || '');
  const result=[];
  let start=0;
  for(const match of input.matchAll(/[.!?]\s+/g)) {
    const end=match.index+1;
    const before=input.slice(Math.max(0,end-24),end);
    const after=input.slice(end+match[0].length-1,end+match[0].length+32);
    if(/\bsq\.$/i.test(before) && /^\s*ft\b/i.test(after)) continue;
    if(/\bsq\.\s*ft\.$/i.test(before) && /^\s*(?:[a-z-]+ ){0,2}(?:manufactur|production|industrial|facilit|plant|warehouse|factory|office|building)/i.test(after)) continue;
    if(/\b(?:\d+[a-z]? [nsew]|ste|bldg|fl)\.$/i.test(before)) continue;
    result.push(input.slice(start,end).trim());
    start=match.index+match[0].length;
  }
  result.push(input.slice(start).trim());
  return result.filter(Boolean);
}

// Bind a finite predicate to its grammatical subject. A participle in
// "software for people operating ..." cannot be the main predicate.
const predicate=/^(.{1,160}?)\s+(operate|operates|run|runs|manufacture|manufactures|produce|produces|assemble|assembles|fabricate|fabricates|own|owns|manage|manages|award|awards|purchase|purchases|procure|procures|contracts? for|outsource|outsources|issue|issues|seek|seeks|oversee|oversees|provide|provides|offer|offers|is responsible for)\b\s*(.*)$/i;
const modifier=/\s+(?:currently|also|now|still|directly|actively|locally|proudly|jointly|presently|independently|successfully|primarily|exclusively|already|personally|regularly|continuously|routinely|today|ourselves|do|does)$/i;
const progressive={operating:'operate',running:'run',manufacturing:'manufacture',assembling:'assemble',producing:'produce',fabricating:'fabricate'};
function relation(line) {
  // Parse the auxiliary and participle as one predicate. An embedded
  // participle without a finite auxiliary cannot establish an operator.
  const main=line.replace(/\b(?:is|are)\s+((?:[a-z]+ly )?)(operating|running|manufacturing|assembling|producing|fabricating)\b/i,
    (_,modifier,verb)=>modifier+progressive[verb.toLowerCase()]);
  const match=predicate.exec(main);
  if(!match) return null;
  // A relative-clause predicate does not determine the main speaker.
  if(/\b(?:where|who|whose|which|that)\b/i.test(match[1])) return null;
  let subject=match[1];
  while(modifier.test(subject)) subject=subject.replace(modifier,'');
  return {subject,verb:match[2].toLowerCase(),object:match[3]};
}

const serviceObject=/\b(?:software|simulat\w*|virtual|training|models?|consult\w*|advis\w*|directories|directory|vendors?|clients?|customers?|services?|tours?|visitors?|replicas?|designs?|plans?|their|other companies)\b/i;
function physicalObject(text) {
  const noun=site.exec(text);
  if(!noun) return false;
  const description=text.slice(0,noun.index);
  if(serviceObject.test(description) || /\b(?:for|of|to|at|in|that|who|whose|operating|operates|on behalf)\b/i.test(description)) return false;
  const tail=text.slice(noun.index+noun[0].length);
  return /^(?:$|[.,;:!?]| (?:at|on|in|from|only|solely|strictly|exclusively|where|which|that|with|serving|of|located|based|for|throughout|since|and)\b)/i.test(tail);
}
function operation(line,own) {
  const claim=relation(line);
  if(claim) {
    const {subject,verb,object}=claim;
    if(!/^(?:we|(?:our|the) (?:company|team|organization))$/i.test(subject) && !own(subject)) return false;
    if(/^(?:operates?|runs?)$/.test(verb)) return physicalObject(object);
    // Direct production must be at the speaker's physical premises. The
    // product alone, a client site or a customer profile is insufficient.
    if(/^(?:manufactures?|produces?|assembles?|fabricates?)$/.test(verb)) {
      const place=/\b(?:at|in|inside|within|from) (?:our|this|the) (.+)/i.exec(object);
      return !!place && !serviceObject.test(object.slice(0,place.index)) && physicalObject(place[1]);
    }
  }
  const physicalSubject=/^(?:our|the|this)\s+(.+?)\s+(?:(?:has|have|is|are|remains?) )?(?:(?:currently|now|still) )?(?:operational|operating|running|active|operates|opened|reopened|in operation|in production)\b/i.exec(line);
  return !!physicalSubject && physicalObject(physicalSubject[1]);
}

function accessPolicy(line) {
  if(procurement.test(line) || /\b(?:operate[sd]?|runs?|running|operating|manufactures?|produces?)\b/i.test(line)) return false;
  if(visiting.test(line)) {
    // Scope denial to access, never to business activity or authority.
    if(/^(?:we (?:do not |don't |never )?(?:offer|provide|permit|allow|arrange|host|give|welcome)|(?:no |our |the )?(?:public |guided |facility |plant )?(?:tours?|visitors?|visits?))\b/i.test(line)) return true;
    if(accessSubject.test(line) && /\b(?:required?|requires|needed|needs?|book\w*|reserv\w*|must|allowed|permitted|appointment|optional|welcome|access|open for|closed to)\b/i.test(line)) return true;
  }
  return accessSubject.test(line) && hours.test(line) && frequency.test(line);
}

function classifyClaim(line,own) {
  if(terminal.test(line)) return 'contradiction';
  const relevant=site.test(line) || procurement.test(line) || activity.test(line);
  if(accessPolicy(line)) return 'access';
  if(relevant && (denial.test(line) || /\b(?:closed|shut down)\b/i.test(line))) return 'contradiction';
  if(!relevant) return 'context';
  if(planned.test(line)) {
    if(site.test(line) && /\b(?:first|only|sole)\b/i.test(line)) return 'contradiction';
    return 'noncurrent';
  }
  if(/\b(?:previously|historically|operated|ran|was operating|were operating)\b/i.test(line)) return 'noncurrent';
  if(operation(line,own)) return 'operation';
  if(site.test(line) && serviceObject.test(line) && !procurement.test(line)) return 'indirect';
  if(procurement.test(line)) return 'buyer';
  return 'context';
}

// Keep the original excerpts. A neighboring actor separated by a clause
// boundary must independently satisfy the page's speaker rules.
function statementClauses(text) {
  return String(text || '').split(/\s*;\s*|\s+(?:but|whereas|while|however)\s+|(?:,\s*|\s+and\s+)(?=(?:we|our|they|their)\b|[\w'’ -]{1,64} (?:operates|manages|purchases|owns|runs)\b)/i)
    .map(line=>line.trim()).filter(Boolean);
}

function classifyStatement(text,own=()=>false) {
  const claims=sentences(text).flatMap(statementClauses)
    .map(line=>classifyClaim(line.replace(/\s+([.,!?])/g,'$1'),own));
  const contradiction=claims.includes('contradiction');
  const usable=!contradiction && claims.some(kind=>['context','operation','buyer'].includes(kind));
  return {
    contradiction,usable,
    current:usable && claims.includes('operation'),
    accessOnly:claims.length>0 && claims.every(kind=>kind==='access'),
  };
}
function contradictsQualification(text) {
  return classifyStatement(text).contradiction;
}
module.exports={classifyStatement,sentences,relation,statementClauses,contradictsQualification};
