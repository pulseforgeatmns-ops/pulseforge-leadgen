'use strict';

// Claims are evaluated before truncation or assignment of an evidence kind.
// A schedule describes access, a project describes intent, and neither is
// evidence of operating a site. A contrary fact anywhere still vetoes use.
const site=/\b(?:facilit(?:y|ies)|plants?|factories|factory|warehouses?|offices?|worksites?|sites?|premises|distribution cent(?:er|re)s?)\b/i;
const procurement=/\b(?:janitorial|cleaning|procure\w*|purchas\w*|vendor\w*|contracts?|rfps?|bids?|outsourc\w*|buy(?:er|ing)?|authority|facilities (?:director|manager|team))\b/i;
const activity=/\b(?:operat\w*|manufactur\w*|distribution|maintenance|production)\b/i;
const denial=/\b(?:not|no|none|zero|never|neither|without|lack(?:s|ed|ing)?|absen(?:t|ce)|unavailable|unable|unauthori[sz]ed|cannot|formerly|former|used to|ceas(?:e|ed|ing)|discontinued|stopped|nothing)\b|n['’]t\b/i;
const terminal=/\b(?:permanent(?:ly)? (?:clos(?:ed|ure|ing)|shut(?:ting)? down)|(?:closed|shut down) (?:permanently|for good)|out of business|ceased (?:all )?operations|demoli(?:shed|tion)|razed|dismantled|decommissioned|vacated)\b/i;
const planned=/\b(?:will|would|could|might|may (?:operate|open|run|be)|intend\w*|plan(?:s|ned|ning)?|proposed|future|upcoming|expect\w*|scheduled|projected|opening soon|set to|going to|under construction|to be built|hopes? to|aims? to)\b/i;
const frequency=/\b(?:week(?:end|day)s?|(?:mon|tues|wednes|thurs|fri|satur|sun)days?|holidays?|daily|nightly|overnight|after hours|until|temporar(?:y|ily)|for (?:repairs|maintenance|renovations)|to (?:the )?(?:public|visitors)|\d+(?::\d\d)?\s*[ap]\.?m\.?)\b/i;
const visiting=/\b(?:appointments?|tours?|reservations?|visits?|visitors?|visiting|admission|entry|access)\b/i;
const hours=/\b(?:open|closed|closes?|closure|shut down|hours|unavailable)\b/i;
const accessSubject=/^(?:we(?: are|['’]re)? (?:temporarily |currently )?(?:open|closed|shut|require|welcome|allow)|(?:our|the|an?|no|all) (?:(?:manufacturing|production|main|front|business|visitor|facility|plant|office) )?(?:facilit(?:y|ies)|office|plant|factory|warehouse|site|hours|appointments?|tours?|reservations?|visits?|visitors?|public|entrance|access)|visitors?|visits?|appointments?|tours?|office|facility|plant|open|closed|temporarily)\b/i;
const activeVerb=/\b(?:operates?|runs?|operating|running)\b/i;
// Check what the business operates. A contractor operating a service
// for someone else's plant or an operator of facility tours is insufficient.
const facilityObject=/^(?:(?!for |of |to |at |in |their |services? |tours? )[\w,-]+ ){0,8}(?:facilit(?:y|ies)|plants?|factories|factory|warehouses?|offices?|sites?|premises|distribution cent(?:er|re)s?)(?=$|[.,;:!?]| (?:at|on|in|from|only|solely|strictly|exclusively|where|which|that|with|serving|of|located|based|for|throughout|since|and)\b)/i;
const activeSite=/\b(?:facilit(?:y|ies)|plant|factory|warehouse|office|site|premises|distribution cent(?:er|re)) (?:has |have |is |are |remains? )?(?:currently |now |still )?(?:operational|operating|running|active|operates|opened|reopened|in operation|in production)\b/i;

function accessPolicy(line) {
  // Require an access or hours subject. Never let a visitor word silence
  // a claim about a purchaser, an operation, or a named third party.
  if(procurement.test(line) || activeVerb.test(line)) return false;
  if(!accessSubject.test(line)) return false;
  if(hours.test(line) && frequency.test(line)) return true;
  return visiting.test(line) && /\b(?:required?|requires|needed|needs?|book\w*|reserv\w*|must|allowed|permitted|appointment|by appointment|optional|welcome|access)\b/i.test(line);
}

function classifyClaim(line) {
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
  // An operator needs a physical object or an operating predicate on a
  // physical site. A role title, brochure or tour is not that object.
  const action=activeVerb.exec(line);
  const object=action && line.slice(action.index+action[0].length).trim();
  if(activeSite.test(line) || (object && facilityObject.test(object))) return 'operation';
  if(procurement.test(line)) return 'buyer';
  return 'context';
}

// Keep the original excerpts. A neighboring actor separated by a clause
// boundary must independently satisfy the page's speaker rules.
function statementClauses(text) {
  return String(text || '').split(/\s*;\s*|\s+(?:but|whereas|while|however)\s+|(?:,\s*|\s+and\s+)(?=(?:we|our|they|their)\b|[\w'’ -]{1,64} (?:operates|manages|purchases|owns|runs)\b)/i)
    .map(line=>line.trim()).filter(Boolean);
}

function classifyStatement(text) {
  const claims=String(text || '').trim().replace(/\s+([.,!?])/g,'$1')
    .split(/(?<=[.!?])\s+/).flatMap(statementClauses)
    .filter(Boolean).map(classifyClaim);
  const contradiction=claims.includes('contradiction');
  const usable=!contradiction && claims.some(kind=>kind!=='access' && kind!=='noncurrent');
  return {
    contradiction,usable,
    current:usable && claims.includes('operation'),
    accessOnly:claims.length>0 && claims.every(kind=>kind==='access'),
  };
}
function contradictsQualification(text) {
  return classifyStatement(text).contradiction;
}
module.exports={classifyStatement,statementClauses,contradictsQualification};
