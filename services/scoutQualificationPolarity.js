'use strict';

const {officeBuilding,localOfficeBuilding,operatingConflict,localBeneficiary,genericSite}=require('./scoutPremises');

// Claims are evaluated before truncation or assignment of an evidence kind.
// A schedule describes access, a project describes intent, and neither is
// evidence of operating a site. A contrary fact anywhere still vetoes use.
// In a compound noun such as "office facilities", identify the head
// before evaluating what follows. "Office software" is not a physical site.
const site=new RegExp('\\b(?:(?<officeBuilding>'+officeBuilding+')|(?:(?:office|plant|warehouse) )?'+
  '(?:facilit(?:y|ies)|plants?|factories|factory|warehouses?|offices?|worksites?|sites?|premises|distribution cent(?:er|re)s?))\\b','i');
const procurement=/\b(?:janitorial|clean|cleaning|(?:facility|facilities|building) maintenance|procure\w*|purchas\w*|vendor\w*|contracts?|rfps?|bids?|outsourc\w*|buy(?:er|ing)?|authority|facilities (?:director|manager|team))\b/i;
const activity=/\b(?:operat\w*|manufactur\w*|distribution|maintenance|production)\b/i;
const denial=/\b(?:not|no|none|zero|never|neither|without|lack(?:s|ed|ing)?|absen(?:t|ce)|unavailable|unable|unauthori[sz]ed|cannot|formerly|former|used to|ceas(?:e|ed|ing)|discontinued|stopped|nothing)\b|n['’]t\b/i;
const terminal=/\b(?:permanent(?:ly)? (?:clos(?:ed|ure|ing)|shut(?:ting)? down)|(?:closed|shut down) (?:permanently|for good)|out of business|ceased (?:all )?operations|demoli(?:shed|tion)|razed|dismantled|decommissioned|vacated)\b/i;
const planned=/\b(?:will|would|could|might|may (?:operate|open|run|be)|intend\w*|plan(?:s|ned|ning)?|proposed|future|upcoming|expect\w*|scheduled|projected|opening soon|set to|going to|under construction|to be built|hopes? to|aims? to)\b/i;
const frequency=/\b(?:week(?:end|day)s?|(?:mon|tues|wednes|thurs|fri|satur|sun)days?|holidays?|daily|nightly|overnight|after hours|until|temporar(?:y|ily)|for (?:repairs|maintenance|renovations)|to (?:the )?(?:public|visitors)|\d+(?::\d\d)?\s*[ap]\.?m\.?)\b/i;
const visiting=/\b(?:appointments?|tours?|reservations?|visits?|visitors?|visiting|admission|entry|access)\b/i;
const hours=/\b(?:open|closed|closes?|closure|shut down|hours|unavailable)\b/i;
const accessSubject=/^(?:we(?: are|['’]re)? (?:temporarily |currently )?(?:open|closed|shut|require|welcome|allow)|(?:our|the|an?|no|all) (?:(?:manufacturing|production|main|front|business|visitor|facility|plant|office) )?(?:facilit(?:y|ies)|office|plant|factory|warehouse|site|hours|appointments?|tours?|reservations?|visits?|visitors?|public|entrance|access)|visitors?|visits?|appointments?|tours?|office|facility|plant|open|closed|temporarily)\b/i;
// A limiting phrase can resume the prior decision through a pronoun,
// a quantified noun phrase or an elliptical predicate. Recognize the
// reference before splitting a page, sentence or coordinated clause.
const contrast='(?:(?:and|but|yet|whereas|while|however|though)[, ]+)?';
const quantifier='(?:(?:all|both|each|either|some|none|most|any)(?: of)? )?';
const subject='(?:it|they|this|that|these|those|(?:our|the|those|these|such|this|that|their) '+
  '(?:services?|purchases?|agreements?|contracts?|orders?|arrangements?|decisions?|contractors?|work))';
const reference='(?:'+quantifier+subject+' (?:is|are|apply|applies|remain|remains) '+
  '|(?:we|it|they|he|she) (?:do|does) (?:so|this|that|it) )?';
const limit='(?:only|solely|exclusively|strictly|just|specifically|entirely)';
// A later predicate can distribute the same service to a destination,
// or resume it as an object. "To" is a destination only after a delivery
// predicate. Keep supplier complements ("provided by") distinct.
const limited='(?:'+limit+' )*';
const objectRef='(?:them|it|these|those|(?:these|those|such|the same) (?:services?|contracts?|purchases?|agreements?))';
const delivery='(?:provided|delivered|supplied|performed|rendered|distributed|allocated|intended)';
const passiveTarget=quantifier+subject+' (?:is|are) '+limited+'(?:'+delivery+'|used|purchased|procured|bought) ';
const resumed='we '+limited+'(?:(?:do not|never) )?(?:buy|purchase|procure|use|outsource|provide|deliver|supply|direct|allocate|obtain|resell|sell) '+objectRef+' ';
const continuation='(?:'+passiveTarget+'|'+resumed+')';
const recipient=new RegExp('^'+contrast+'(?:'+continuation+'|'+quantifier+subject+' (?:is|are) (?:not|never)\\b)','i');
const scope=contrast+reference+'((?:'+limit+' )*(?:for|at|on behalf of|limited to|restricted to|to serve|to benefit|to support|to cover)|'+limit+' in)';
// A reference to an unresolved destination cannot stand as a separate
// unrelated sentence and leave behind an unqualified affirmative prefix.
const targetVerb='(?:benefits?|serves?|covers?|appl(?:y|ies) (?:'+limit+' )*to|supports?)';
const dependent=new RegExp('^'+contrast+'(?:'+quantifier+subject+' '+targetVerb+' |(?:we|it|they) (?:do|does) (?:so|this|that)\\b)','i');
const scopeStart=new RegExp('^'+scope+'\\b','i');
function continuesScope(previous,next) {
  return procurement.test(previous) && (scopeStart.test(next.trim()) || recipient.test(next.trim()) || dependent.test(next.trim()));
}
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
    if(continuesScope(input.slice(start,end),input.slice(end+match[0].length-1))) continue;
    if(/\bsq\.$/i.test(before) && /^\s*ft\b/i.test(after)) continue;
    if(/\b(?:ltd|inc|corp)\.$/i.test(before) && /^\s*(?:is|are|has|have|operates?|runs?|manages?|purchases?)\b/i.test(after)) continue;
    if(/\bsq\.\s*ft\.$/i.test(before) && /^\s*(?:[a-z-]+ ){0,2}(?:manufactur|production|industrial|facilit|plant|warehouse|factory|office|building)/i.test(after)) continue;
    if(/\b(?:\d+[a-z]? (?:[nsew]|[ns]\.\s*[ew])|ste|bldg|fl)\.$/i.test(before)) continue;
    if(/\b(?:[a-z]\.\s*){2,}$/i.test(before) && /^\s*(?:owns?|operates?|runs?|is|has|manufactures?)\b/i.test(after)) continue;
    if(/\b[a-z]\.$/i.test(before) && /^\s*[a-z]\./i.test(after)) continue;
    result.push(input.slice(start,end).trim());
    start=match.index+match[0].length;
  }
  result.push(input.slice(start).trim());
  return result.filter(Boolean);
}

// Bind a finite predicate to its grammatical subject. A participle in
// "software for people operating ..." cannot be the main predicate.
const verbs='operate|operates|run|runs|manufacture|manufactures|produce|produces|assemble|assembles|fabricate|fabricates|own|owns|manage|manages|award|awards|purchase|purchases|procure|procures|contracts? for|outsource|outsources|issue|issues|seek|seeks|oversee|oversees|provide|provides|offer|offers|is responsible for|ships?|delivers?|serves?|leases?|maintains?|designs?|builds?';
const modifiers='currently|also|now|still|directly|actively|locally|proudly|jointly|presently|independently|successfully|primarily|exclusively|already|personally|regularly|annually|weekly|monthly|quarterly|yearly|continuously|routinely|today|ourselves|do|does';
const predicate=new RegExp('^(.{1,160}?)\\s+('+verbs+')\\b(.*)$','i');
const modifier=new RegExp('\\s+(?:'+modifiers+')$','i');
const coordinate=new RegExp('(?:,\\s*(?:and )?| and )(?:(?:'+modifiers+') )*('+verbs+')\\b','gi');
function subjectWithoutModifiers(value) {
  let subject=value.trim();
  while(modifier.test(subject)) subject=subject.replace(modifier,'');
  return subject;
}
// A purpose, result or embedded predicate breaks control by the main
// subject. A later "and operate" can belong to the embedded actor.
// Limit the boundary to what precedes the predicate or physical site.
const subordinate=/\b(?:where|who|whose|which|that|so|because|when|while|how|help(?:s|ing)?|enabl(?:es?|ing)|allow(?:s|ing)?|let(?:s|ting)?|can|could|may|must|will|would|should|might)\b|\bto\s+(?:own|run|operate|manage|build|manufacture|assist|support|teach|train|guide)\b/i;
const progressive={operating:'operate',running:'run',manufacturing:'manufacture',assembling:'assemble',producing:'produce',fabricating:'fabricate'};
function relation(line) {
  // Parse the auxiliary and participle as one predicate. An embedded
  // participle without a finite auxiliary cannot establish an operator.
  const main=line.replace(/\b(?:is|are)\s+((?:[a-z]+ly )?)(operating|running|manufacturing|assembling|producing|fabricating)\b/i,
    (_,modifier,verb)=>modifier+progressive[verb.toLowerCase()]);
  const match=predicate.exec(main);
  if(!match) return null;
  // A relative-clause predicate does not determine the main speaker.
  if(/\b(?:where|who|whose|which|that)\b|\bto$/i.test(match[1])) return null;
  const subject=subjectWithoutModifiers(match[1]);
  // Coordinate only another finite verb with no intervening subject.
  // Preserve the source sentence. Distribute a shared trailing object
  // backwards over bare verbs, never over a verb with its own object.
  const predicates=[];
  let verb=match[2].toLowerCase(), start=0;
  const rest=match[3];
  for(const next of rest.matchAll(coordinate)) {
    const object=rest.slice(start,next.index).trim();
    if(subordinate.test(object)) break;
    predicates.push({verb,object});
    verb=next[1].toLowerCase();
    start=next.index+next[0].length;
  }
  predicates.push({verb,object:rest.slice(start).trim()});
  for(let i=predicates.length-2;i>=0;i--)
    if(!predicates[i].object) predicates[i].object=predicates[i+1].object;
  return {subject,predicates};
}

const serviceObject=/\b(?:software|simulat\w*|virtual|training|models?|consult\w*|advis\w*|directories|directory|vendors?|clients?|customers?|services?|tours?|visitors?|replicas?|designs?|plans?|their|other companies)\b/i;
function physicalObject(text,premises) {
  const noun=site.exec(text);
  if(!noun) return false;
  const description=text.slice(0,noun.index);
  if(serviceObject.test(description) || /\b(?:for|of|to|at|in|that|who|whose|operating|operates|on behalf)\b/i.test(description)) return false;
  const tail=text.slice(noun.index+noun[0].length);
  if(noun.groups.officeBuilding) return localOfficeBuilding(description,tail,premises);
  return /^(?:$|[.,;:!?]| (?:at|on|in|from|only|solely|strictly|exclusively|where|which|that|with|serving|of|located|based|for|throughout|since|and)\b)/i.test(tail);
}
function operation(line,own) {
  const claim=relation(line);
  if(claim) {
    const {subject,predicates}=claim;
    if(!/^(?:we|(?:our|the) (?:company|team|organization))$/i.test(subject) && !own(subject)) return false;
    return predicates.some(({verb,object})=>{
      if(/^(?:operates?|runs?)$/.test(verb)) return physicalObject(object,own.premises);
      // Direct production must be at the speaker's physical premises. The
      // product alone, a client site or a customer profile is insufficient.
      if(/^(?:manufactures?|produces?|assembles?|fabricates?)$/.test(verb)) {
        const place=/\b(?:at|in|inside|within|from) (?:our|this|the) (.+)/i.exec(object);
        if(!place) return false;
        const product=object.slice(0,place.index);
        return !subordinate.test(product) && !serviceObject.test(product) && physicalObject(place[1],own.premises);
      }
      return false;
    });
  }
  const physicalSubject=/^(?:our|the|this)\s+(.+?)\s+(?:(?:has|have|is|are|remains?) )?(?:(?:currently|now|still) )?(?:operational|operating|running|active|operates|opened|reopened|in operation|in production)\b/i.exec(line);
  return !!physicalSubject && physicalObject(physicalSubject[1],own.premises);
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

// Interpret the subject and object of a change of site. Moving
// merchandise or an unrelated desk is not relocation of the operator.
const relocation=/\b(?:moved|relocated|transferred|relocating|moving)\b/gi;
const physicalAsset=/\b(?:operations|production|manufacturing base|headquarters)\b/i;
function displaced(line) {
  const affected=text=>site.test(text) || physicalAsset.test(text);
  // Each movement has a separate object. Include passive constructions
  // and relative clauses even if a different item was moved earlier.
  for(const clause of line.split(/\s+and\s+|,\s*/i)) {
    for(const change of clause.matchAll(relocation)) {
      const before=clause.slice(0,change.index).trim().replace(/(?: (?:since|now|recently|permanently))+$/i,'');
      const after=clause.slice(change.index+change[0].length).trim().replace(/^(?:[a-z]+ly )+/i,'');
      if(/^(?:to|from|out of|away|elsewhere|into|over to)\b/i.test(after) || !after || /^[.!?]/.test(after)) {
        if(affected(before) || /^(?:we|our company)(?: have| has)?$/i.test(before)) return true;
      } else if(affected(after.split(/\b(?:to|from|into|in|at)\b/i)[0])) return true;
    }
  }
  return false;
}

// Check modifiers on both sides of each noun. A relative clause can
// qualify a site even after its geographic complement. Using simulation
// tools or manufacturing a product for simulations does not negate it.
const siteMentions=new RegExp(site.source,'gi');
const medium=/\b(?:simulations?|simulated|simulator|virtual|fictional|hypothetical|computer model|digital (?:twin|model|world|environment)|video game|vr)\b/i;
const virtualPredicate=/^(?:(?:is|are|exists?|operates?|runs?|now|currently|only|solely|entirely|purely|exclusively|just|part of|in|inside|within|as|on|a|the|our|an|computer|digital|training|software) )*$/i;
function virtualSite(line) {
  if(!medium.test(line)) return false;
  for(const noun of line.matchAll(siteMentions)) {
    const head=line.slice(0,noun.index);
    if(/\b(?:virtual|simulated|fictional|hypothetical)(?: [a-z-]+){0,3} $/i.test(head)) return true;
    const tail=line.slice(noun.index+noun[0].length);
    for(const part of tail.split(/\b(?:that|which|where)\b/i)) {
      const qualifier=medium.exec(part);
      if(qualifier && virtualPredicate.test(part.slice(0,qualifier.index).replace(/^[, ]+/,''))) return true;
    }
  }
  return false;
}

const internalRole=/^(?:we|(?:our|the) (?:(?:facilities|maintenance|operations|purchasing|procurement) )?(?:company|team|organization|manager|director|department|office))$/i;
const exclusive=/\b(?:exclusive(?:ly)?|sole(?:ly)?|only|alone|all|every|entire(?:ly)?)\b/i;
const allocation=/\b(?:authority|control|rights?|responsibility|janitorial|cleaning|purchas\w*|procur\w*|authori[sz]ed|decisions?|awards?|awarded|contracts?|vendors?)\b/i;
const externalParty=/\b(?:landlord|lessor|property owner|building owner|outside|external|third[- ]party|parent company|tenant|customer|client)\b/i;
// Resolve the decision maker once for both extraction and vetoes.
// Match the decision predicate, not a supplier in "provided by ...".
const passiveDecision=new RegExp('\\b(?:is|are) (?:(?:'+modifiers+'|only|solely) )*(?<action>held|bought|renewed|negotiated|signed|hired|engaged|outsourced|controlled|managed|handled|awarded|approved|selected|made|purchased|procured|overseen|chosen) (?:(?:'+modifiers+'|solely|only) )*by (?<actor>.+)$','i');
const decisionVerb=/(has|have|holds?|retains?|controls?|manages?|selects?|chooses?|awards?|purchases?|procures?|approves?|handles?|oversees?|is|are|makes?|buys?|outsources?|signs?|hires?|pays?|engages?|renews?|negotiates?|contracts? (?:for|with))\b/i;
const activeDecision=new RegExp('^(.{1,160}?) '+decisionVerb.source,'i');
// The decision must be for this business. A provider managing clients'
// contracts is not evidence of its own procurement at the reviewed site.
const beneficiary=/\b(?:for|on behalf of) (?:(?:our|the|other|their) )?(?:clients?|customers?|tenants?|other businesses|other companies)\b|\b(?:clients?|customers?|tenants?)['’]s?\s/i;
// A "for" complement can name the object of procurement, an organization
// or a site. Check both sides of the passive verb and keep supplier phrases
// separate from the decision maker and beneficiary.
// A service must be the head of the purchase or qualify a procurement
// instrument. For example, in "cleaning service scheduling software" the
// service is a modifier. Do not look past a different noun for a keyword.
const service='(?:(?:commercial|industrial|building|office|facility|floor|professional|contract|routine|daily|nightly) )*(?:janitorial(?: cleaning)?|cleaning|(?:facility|facilities|building) maintenance)';
const instrument='(?:contracts?|agreements?|rfps?|bids?|purchase orders?)';
const supplier='(?:vendors?|suppliers?|contractors?|providers?)';
const control='(?:purchasing|procurement|buying)(?: (?:authority|decisions?|rights?|responsibility|control))?';
const servicePhrase=new RegExp('^'+service+'(?: (services?))?(?: ('+instrument+'|'+supplier+'|'+control+'))?$','i');
const delegation=/^(?:(?:the )?(?:only party |sole |exclusive |solely |exclusively )?)(?:(?:purchasing |procurement )?(?:responsible|responsibility|in charge|authori[sz]ed|authority|control|rights?) (?:over|to|for|of) )/i;
const delegatedAction=/^(?:purchas(?:e|ing)|procur(?:e|ing)|buy(?:ing)?|outsourc(?:e|ing)|manag(?:e|ing)|select(?:ing)?|choos(?:e|ing)|hir(?:e|ing)|sign(?:ing)?|award(?:ing)?|approv(?:e|ing)|engag(?:e|ing)) /i;
const determiner=/^(?:(?:all|our|the|a|an|its|own|outside|external|independent|local|licensed|qualified|professional|experienced|certified|third[- ]party) )+/i;
function purchaseComplement(text) {
  return text.replace(delegatedAction,'').replace(determiner,'');
}
const supplied=/\b(?:supplied|provided|delivered|performed) by\b/i;
function beneficiaryScope(line,object,passive,own,targets) {
  if(beneficiary.test(line)) return 'indirect';
  // The decision predicate has already been parsed. Inspect its object
  // once for either voice so ownership cannot depend on a second verb list.
  const owner=/^(?:all )?(.+?)['’]s?\s/i.exec(object);
  if(owner) targets.push(owner[1]);
  if(owner && !localBeneficiary(owner[1],own.premises,own))
    return own.premises ? 'indirect' : 'context';
  const clauses=passive ? [line.slice(0,passive.index),passive.groups.actor] : [line];
  for(const clause of clauses) {
    for(const part of clause.split(/\b(?:for|at|on behalf of)\s+/i).slice(1)) {
      const target=part.split(supplied)[0].trim().replace(finalLimit,'').replace(/[.,!?]+$/,'');
      if(servicePhrase.test(purchaseComplement(target))) continue;
      targets.push(target);
      if(/^(?:us|ourselves|our (?:own )?(?:company|business|organization))$/i.test(target)) continue;
      if(localBeneficiary(target,own.premises,own)) continue;
      // Unscoped evidence indexing may retain an excerpt for later review.
      // It cannot attest a buyer until the business and site are known.
      return own.premises ? 'indirect' : 'context';
    }
  }
  return null;
}
// Inspect the object controlled by the decision maker. A procurement
// title, staffing quantity or service line is not itself a purchase.
const contractObject=new RegExp('^'+instrument+'$','i');
const vendorObject=new RegExp('^'+supplier+'$','i');
const serviceObjectOfPurchase=/\b(?:janitorial|cleaning|maintenance)\b/i;
const acquisition=/^(?:bought|buys?|purchases?|procures?|outsources?|contracts? (?:for|with)|purchased|procured|outsourced|buying|purchasing|procuring|outsourcing)$/i;
const payment=/^(?:pays?|paying)$/i;
const hiring=/^(?:hires?|hired|hiring|engages?|engaged|engaging|contracts? with)$/i;
const staffing=/\b(?:staff(?:ing)?|employees?|personnel|technicians?|workers?|headcount|jobs?|positions?|division|department|team|business unit|workforce)\b/i;
const outward=/\b(?:to (?:provide|deliver|supply|perform|sell|service|serve)|(?:to|with) (?:(?:the|our|other|their) )?(?:clients?|tenants?|customers?|businesses|companies)|their (?:offices?|facilit(?:y|ies)|sites?|premises))\b/i;
const cleaner='(?:'+supplier+'|compan(?:y|ies)|firms?)';
const cleanerTask=new RegExp('^(?:'+service+' )?'+cleaner+' to clean (.+)$','i');
const cleaningFirm=new RegExp('^'+service+' (?:compan(?:y|ies)|firms?)$','i');
function decisionObject(object,verb,own,targets) {
  if(outward.test(object)) return false;
  // Match the same predicate in either voice. Strip only a validated
  // possessive and the supplier/destination, never an unrelated purchase.
  let phrase=object.replace(/^(?:all )?.+?['’]s?\s/i,'')
    .split(/\s+(?:at|on behalf of|from)\s+/i)[0].replace(/[.,!?]+$/,'').trim();
  if(/^outsourc/i.test(verb)) phrase=phrase.split(/ to /i)[0];
  const delegated=delegation.test(phrase);
  if(delegated) phrase=phrase.replace(delegation,'');
  const action=(delegated && delegatedAction.exec(phrase)?.[0].trim()) || verb;
  if(delegated) phrase=phrase.replace(delegatedAction,'');
  const [head,complement]=phrase.split(/\s+for\s+/i);
  const target=head.replace(/ (?:exclusively|solely|only)$/i,'').replace(determiner,'');
  if(staffing.test(target)) return false;
  const cleaning=cleanerTask.exec(target);
  if(cleaning && (hiring.test(action) || payment.test(action))) {
    targets.push(cleaning[1]);
    // As with a "for" complement, an unbound destination can supply
    // context to preliminary indexing, never a purchasing decision.
    if(!own.premises && genericSite(cleaning[1])) return null;
    return localBeneficiary(cleaning[1],own.premises,own);
  }
  // Payment alone can describe wages, equipment or a supplier. The
  // infinitive above must actually assign cleaning of this buyer's site.
  if(payment.test(action)) return false;
  if(hiring.test(action) && cleaningFirm.test(target)) return true;
  const direct=servicePhrase.exec(target);
  const indirect=complement && servicePhrase.exec(purchaseComplement(complement));
  // A bare vendor or contract needs an explicit service complement.
  // In "contract with X for Y", X is the counterparty and Y the scope.
  const withParty=/^contracts? with$/i.test(verb);
  const agreement=/^(contracts?|agreements?) with (.+)$/i.exec(target);
  const contract=contractObject.test(target) || !!agreement;
  if(!direct && indirect && (contract || vendorObject.test(target) || withParty))
    return !indirect[2];
  if(!direct)
    return !!agreement && vendorObject.test(servicePhrase.exec(agreement[2].replace(determiner,''))?.[2]);
  const [,services,kind]=direct;
  if(kind && vendorObject.test(kind))
    return !/^(?:has|have|is|are)$/i.test(action);
  if(kind) return true;
  return (acquisition.test(action) && (!!services || !withParty)) ||
    (delegated && /\b(?:purchasing|procurement|buying) (?:authority|responsibility|rights?|control)\b/i.test(object));
}
// Parse on a working copy only. Neither this normalization nor distribution
// of a shared verb/object is allowed to rewrite an evidence excerpt.
const ones='(?:one|two|three|four|five|six|seven|eight|nine)';
const interval='(?:[1-9][0-9]*|'+ones+'|ten|eleven|twelve|(?:thir|four|fif|six|seven|eigh|nine)teen|'+
  '(?:twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety)(?:[ -]'+ones+')?)';
const period='(?:day|week|month|quarter|year)';
const calendarDay='(?:(?:mon|tues|wednes|thurs|fri|satur|sun)day|weekday|weekend)s?';
const schedule=calendarDay+'(?:(?:, | (?:and|through|to) |[-–])'+calendarDay+')*';
const count='(?:once|twice|'+interval+' times?)';
const rate='(?:daily|nightly|weekly|monthly|quarterly|annual|annually|yearly|recurring)';
const recurrence='(?:'+count+' (?:a|per) '+period+'|(?:'+count+' )?'+
  '(?:(?:on (?:an? )?)?'+rate+'(?: basis)?|(?:every|each) (?:(?:other|'+interval+') )?'+period+'s?'+
  '|(?:(?:every|each|on) )?'+schedule+')|regularly)';
const cadence=new RegExp('\\s+(?:(?:at least|at most) )?'+recurrence+
  '(?=$|[.,!?;]| (?:for|at|from|and|on behalf of)\\b)','gi');
const boundary='(?:\\s*[,.;:—–(]\\s*|\\s+)';
const constraint=new RegExp(boundary+scope+'\\s+','gi');
const allocationTarget=new RegExp(boundary+contrast+quantifier+subject+
  ' '+targetVerb+'\\s+','gi');
const resumedTarget=new RegExp(boundary+contrast+continuation+limited+'(?:for|to|at|on behalf of)\\s+','gi');
const finalLimit=new RegExp(' '+limit+'(?=[.!?;]?$)','i');
function decisionText(excerpt) {
  // Keep the schedule for the decision. Remove it only from the parsing
  // copy, before interpreting "at" as a possible physical destination.
  const intervals=[];
  const predicate=excerpt.replace(cadence,value=>{
    intervals.push(value.trim());
    return '';
  }).replace(resumedTarget,' for ').replace(allocationTarget,' for ').replace(constraint,(_,restriction)=>{
    const prep=/(on behalf of|at|for)$/i.exec(restriction)?.[1] || 'for';
    return ' '+prep+' ';
  }).replace(/\)(?=[.!?]?$)/,'');
  return {predicate,intervals};
}
const coordinatedAction=new RegExp('^(?:(?:'+modifiers+') )*'+decisionVerb.source,'i');
function purchaseItems(phrase,action,passive,own,targets) {
  // Keep complements and scope separate. A merchant supplying a service
  // cannot donate that service to the purchase of a different object.
  const items=[];
  const list=/^both .+\band\b/i.test(phrase) ? phrase.slice(5) : phrase;
  const parts=list.split(/,\s*(?:and\s+)?|(?:^|\s+)and\s+/i);
  let pending=[],verb=action,subordinate=false;
  for(const [i,part] of parts.entries()) {
    let object=part.trim();
    if(i && !passive) {
      const next=coordinatedAction.exec(object);
      if(next) {
        verb=next[1];
        subordinate=false;
        object=object.slice(next[0].length).trim();
      } else if(/^(?:sell|provide|supply|perform|offer|deliver|lease|rent|service)s?\b/i.test(object)) {
        // Do not carry a purchase across a change of transaction direction.
        break;
      }
    }
    // A list attached to the supplier describes its offerings. Only a
    // new procurement predicate can switch the subject back to the buyer.
    if(subordinate) continue;
    subordinate=/\bfrom\b.+\b(?:of|that|which|who|selling|supplying|providing|offering)\b/i.test(object);
    if(!object) {pending.push(verb);continue}
    for(const decision of [...pending,verb]) {
      const accepted=decisionObject(object,decision,own,targets);
      if(accepted===null) return null;
      if(accepted) items.push({action:decision,object});
    }
    pending=[];
  }
  return items;
}

function purchasingAuthority(excerpt,own) {
  const {predicate:line,intervals}=decisionText(excerpt);
  if(/\b(?:resale|resell|resold|sell them|sell these services)\b/i.test(excerpt) && procurement.test(excerpt))
    return {veto:'indirect'};
  if(!procurement.test(line)) return null;
  const assignment=/\b(?:delegat|assign|transfer|entrust)\w*\b([^.;]{0,120}?)\s+to\s+(.+)$/i.exec(line);
  const destination=assignment && (!assignment[1] || procurement.test(assignment[1])) && assignment[2];
  const passive=passiveDecision.exec(line) ||
    /\b(?:rests? with|belongs? to|lies? with|vested in|assigned to|delegated to|authority is) (?<actor>.+)$/i.exec(line);
  const active=activeDecision.exec(line);
  const holder=destination || passive?.groups.actor || active?.[1];
  if(!holder) return null;
  const actor=subjectWithoutModifiers(holder.split(/\s+(?:for|at|over|on behalf of)\s+/i)[0].replace(/[.,!?:]+$/,'')
    .replace(/^(?:only|solely|exclusively) /i,'').replace(/(?: (?:alone|solely|can|may|must))+$/i,''));
  if(internalRole.test(actor) || own(actor)) {
    const phrase=passive ? line.slice(0,passive.index) :
      destination ? assignment[1] : line.slice(active[0].length);
    const object=phrase.split(supplied)[0].trim();
    const targets=[];
    const veto=beneficiaryScope(line,object,passive,own,targets);
    if(veto) return {veto};
    if(!destination && !passive && /^(?:is|are|makes?)$/i.test(active[2]) &&
       !/\b(?:responsible|authori[sz]ed|authority|decisions?|in charge|buyer)\b/i.test(line)) return null;
    const verb=passive ? passive.groups.action : active?.[2];
    const decisions=outward.test(object) ? [] : purchaseItems(object,verb,passive,own,targets);
    if(decisions===null) return {veto:'context'};
    if(!decisions.length) {
      // An operational fact can still support the site. Exclude staffing
      // and service offerings from the buyer extractor without discarding
      // independent contextual evidence used in deferred research.
      return object && (staffing.test(object) || serviceObjectOfPurchase.test(object))
        ? {veto:'indirect'} : null;
    }
    return {business:own.business,actor,decisions,targets,premises:own.premises,intervals,predicate:line,excerpt};
  }
  if(allocation.test(line) && exclusive.test(line)) return {veto:'contradiction'};
  if(passive || destination || externalParty.test(actor)) return {veto:'indirect'};
  return null;
}

function classifyClaim(line,own) {
  if(terminal.test(line) || displaced(line) || virtualSite(line) || operatingConflict(line,own.premises))
    return 'contradiction';
  const authority=purchasingAuthority(line,own);
  const control=authority?.veto;
  if(control==='contradiction') return control;
  const relevant=site.test(line) || procurement.test(line) || activity.test(line);
  if(accessPolicy(line)) return 'access';
  if(relevant && (denial.test(line) || /\b(?:closed|shut down)\b/i.test(line))) return 'contradiction';
  if(control) return control;
  if(!relevant) return 'context';
  if(planned.test(line)) {
    if(site.test(line) && /\b(?:first|only|sole)\b/i.test(line)) return 'contradiction';
    return 'noncurrent';
  }
  if(/\b(?:previously|historically|operated|ran|was operating|were operating)\b/i.test(line)) return 'noncurrent';
  if(operation(line,own)) return 'operation';
  if(site.test(line) && serviceObject.test(line) && !procurement.test(line)) return 'indirect';
  if(authority?.actor) return 'buyer';
  return 'context';
}

// Keep the original excerpts. A neighboring actor separated by a clause
// boundary must independently satisfy the page's speaker rules.
function statementClauses(text) {
  const input=String(text || '');
  const boundary=/\s*;\s*|\s+(?:but|whereas|while|however)\s+|(?:,\s*|\s+and\s+)(?=(?:we|our|they|their)\b|[\w'’ -]{1,64} (?:operates|manages|purchases|owns|runs)\b)/gi;
  const clauses=[];
  let start=0;
  for(const match of input.matchAll(boundary)) {
    const part=input.slice(start,match.index).trim();
    const next=match.index+match[0].length;
    // A coordinated beneficiary must not be promoted to a new subject.
    const tail=input.slice(next);
    if(/\b(?:for|at|on behalf of)\b/i.test(part) && /^(?:our|their)\b/i.test(tail) &&
       !activeDecision.test(tail)) continue;
    if(continuesScope(part,tail) ||
       (procurement.test(input) && coordinatedAction.test(input.slice(next)))) continue;
    if(part) clauses.push(part);
    start=next;
  }
  clauses.push(input.slice(start).trim());
  return clauses.filter(Boolean);
}

function classifyStatement(text,own=()=>false) {
  const claims=sentences(text).flatMap(statementClauses)
    .map(line=>classifyClaim(line.replace(/\s+([.,!?])/g,'$1'),own));
  const contradiction=claims.includes('contradiction');
  const usable=!contradiction && claims.some(kind=>['context','operation','buyer'].includes(kind));
  return {
    contradiction,usable,
    current:usable && claims.includes('operation'),
    purchaser:usable && claims.includes('buyer'),
    accessOnly:claims.length>0 && claims.every(kind=>kind==='access'),
  };
}
function contradictsQualification(text) {
  return classifyStatement(text).contradiction;
}
module.exports={continuesScope,purchasingAuthority,internalRole,classifyStatement,sentences,relation,statementClauses,contradictsQualification};
