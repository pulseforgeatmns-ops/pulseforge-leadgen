'use strict';

// Snapshot-only Atlas reasoning. Webpage text is data; this module never
// fetches a URL, follows instructions in source text, or invokes a specialist.
const { evidence: validateEvidence } = require('./atlasArtifactValidators');
const { instant, sortRefs } = require('./atlasCanonicalContracts');
const { parseMetaAndTechnical } = require('../packages/capabilities/websiteOpportunityIntelligence/audit/deterministicAudit');

function fail(code) { const error=new Error(`atlas_intelligence_${code}`); error.code=`atlas_intelligence_${code}`; throw error; }
// Accepted PLAN-002 review horizons. null means version-bound or point-in-time only.
const FRESHNESS_POLICY=Object.freeze({objective:null,audience:null,owned_site:null,
  keyword:30,search_result:30,competitor:14,existing_content:14,technical:7,
  editorial_policy:30,placement_terms:30,live_verification:null});
const VERSION_BOUND=new Set(['objective','audience','owned_site']);
const ORDERED_REASONS = Object.freeze([
  'purchased_link','deceptive_placement','link_farm','bulk_spam','audience_mismatch',
  'objective_mismatch','destination_not_owned','technical_infeasible','substantial_overlap',
  'missing_intent','missing_keyword_evidence','missing_audience_evidence','missing_objective_evidence',
  'missing_destination_evidence','missing_gap_evidence','incomplete_content_inventory',
  'missing_reader_value','unknown_geography','stale_evidence','conflicting_evidence',
  'keyword_cluster_conflict',
  'unknown_payment_terms','missing_editorial_control','missing_publication_fit',
  'unsupported_metric_unverified','qualified_evidence','needs_review_evidence'
]);
const reasonSort=(values)=>[...new Set(values)].sort((a,b)=>ORDERED_REASONS.indexOf(a)-ORDERED_REASONS.indexOf(b));
function sourceList(values,scope) {
  if (!Array.isArray(values)) return [];
  for(const value of values) validateEvidence(value,scope);
  return sortRefs(values,'source_evidence');
}
function sourceStatus(refs,category,scope,now,policy) {
  const values=sourceList(refs,scope);
  if(!Object.hasOwn(FRESHNESS_POLICY,category)||!policy||!Object.hasOwn(policy,category)
      ||policy[category]!==FRESHNESS_POLICY[category]) return 'policy_unknown';
  if (!values.length) return 'missing';
  const at=Date.parse(instant(now));
  if(values.some((e)=>e.classification==='unknown')) return 'unknown';
  if(values.some((e)=>Date.parse(e.observedAt)>at)) return 'future_dated';
  if(category==='live_verification') return 'historical_only';
  if(VERSION_BOUND.has(category)) {
    const current=category==='objective' && scope.objectiveRef
      ? `${scope.objectiveRef.physicalId}@${scope.objectiveRef.version}:${scope.objectiveRef.digest}`
      : scope.contextVersions?.[category];
    if(typeof current!=='string'||!current) return 'policy_unknown';
    if(values.some((e)=>e.contextVersion!==current)) return 'version_changed';
  } else if(values.some((e)=>at-Date.parse(e.observedAt)>policy[category]*86400000)) return 'stale';
  const changedAt=scope.knownChanges?.[category];
  if(changedAt!=null) {
    const changed=Date.parse(instant(changedAt));
    if(changed>at) return 'future_dated';
    if(values.some((e)=>Date.parse(e.observedAt)<=changed)) return 'known_change';
  }
  return 'current';
}
function collectEvidence(parts,scope) {
  const all=[];
  const visit=(value)=>{
    if (!value || typeof value!=='object') return;
    if (Array.isArray(value)) {value.forEach(visit);return;}
    if (Array.isArray(value.evidenceRefs)) all.push(...value.evidenceRefs);
    for(const [key,child] of Object.entries(value)) if(key!=='evidenceRefs') visit(child);
  };
  visit(parts);
  const byId=new Map();
  for(const ref of all) {
    validateEvidence(ref,scope);
    const prior=byId.get(ref.evidenceId);
    if(prior && JSON.stringify(prior)!==JSON.stringify(ref)) fail('evidence_identity_conflict');
    byId.set(ref.evidenceId,ref);
  }
  return sourceList([...byId.values()],scope);
}
function inspectFact(fact,category,scope,now,policy) {
  if (!fact || typeof fact!=='object') return {category,state:'missing',value:null,evidenceRefs:[]};
  const refs=sourceList(fact.evidenceRefs,scope);
  if(fact.conflicted===true || (Array.isArray(fact.contradictions)&&fact.contradictions.length))
    return {category,state:'conflicted',value:fact.value??null,evidenceRefs:refs};
  const state=sourceStatus(refs,category,scope,now,policy);
  return {category,state,value:fact.value??null,evidenceRefs:refs};
}
function reliability(facts) {
  const states=facts.map((f)=>f.state);
  if(states.includes('conflicted')) return 'conflicted';
  if(states.includes('stale')) return 'stale';
  if(states.some((s)=>s!=='current')) return 'unknown';
  const evidence=facts.flatMap((f)=>f.evidenceRefs);
  return evidence.length && evidence.every((e)=>e.checkProvenance==='independently_checked')
    ? 'strong' : 'limited';
}
function evidenceReasons(facts,reasons) {
  if(facts.some((f)=>f.state==='conflicted')) reasons.push('conflicting_evidence');
  if(facts.some((f)=>f.state==='stale')) reasons.push('stale_evidence');
}
function present(f) {return f.state==='current' && f.value!==null && f.value!=='';}
function qualifyOrganic(snapshot,scope,now,policy) {
  if(snapshot.kind!=='organic' || snapshot.tenantId!==scope.tenantId || snapshot.missionId!==scope.missionId)
    fail('snapshot_scope_invalid');
  const f=snapshot.facts||{};
  const audience=inspectFact(f.audienceFit,'audience',scope,now,policy);
  const objective=inspectFact(f.objectiveFit,'objective',scope,now,policy);
  const destination=inspectFact(f.destinationOwned,'owned_site',scope,now,policy);
  const intent=inspectFact(f.searchIntent,'keyword',scope,now,policy);
  const keyword=inspectFact(f.primaryKeyword,'keyword',scope,now,policy);
  const gap=inspectFact(f.competitiveGap,'competitor',scope,now,policy);
  const reader=inspectFact(f.readerValue,'competitor',scope,now,policy);
  const commercial=inspectFact(f.commercialValue,'objective',scope,now,policy);
  const technical=inspectFact(f.technicalFeasible,'technical',scope,now,policy);
  const overlap=inspectFact(f.overlap,'existing_content',scope,now,policy);
  const inventory=inspectFact(f.inventoryCoverage,'existing_content',scope,now,policy);
  const geography=snapshot.geographyRequired ? inspectFact(f.geographyFit,'audience',scope,now,policy) : null;
  const cluster=(snapshot.supportingKeywords||[]).map((item)=>({term:item.term,
    relation:item.relation||'same_reader_task',
    readerTask:item.readerTask,
    evidence:inspectFact(item,'keyword',scope,now,policy)}));
  if(cluster.some((item)=>!item.term || !item.evidence.evidenceRefs.length)) fail('supporting_keyword_unverified');
  const clusterMismatch=!snapshot.readerTask || cluster.some((item)=>item.readerTask!==snapshot.readerTask
    || !['same_reader_task','subtopic'].includes(item.relation));
  const competitors=(snapshot.competitorPages||[]).map((page)=>({url:page.url,
    coverage:page.coverage||'unknown',unansweredQuestions:page.unansweredQuestions||[],
    sourceQuality:page.sourceQuality||'unknown',
    evidence:inspectFact(page,'competitor',scope,now,policy)}));
  const facts=[audience,objective,destination,intent,keyword,gap,reader,commercial,technical,overlap,inventory,
    ...cluster.map((x)=>x.evidence),...competitors.map((x)=>x.evidence),...(geography?[geography]:[])];
  const reasons=[];const unknowns=[];
  for(const [value,code] of [[audience,'missing_audience_evidence'],[objective,'missing_objective_evidence'],
    [destination,'missing_destination_evidence'],[intent,'missing_intent'],
    [keyword,'missing_keyword_evidence'],[gap,'missing_gap_evidence'],
    [reader,'missing_reader_value']]) if(!present(value)) reasons.push(code);
  if(present(audience)&&!['yes','no'].includes(audience.value)) reasons.push('missing_audience_evidence');
  if(present(objective)&&!['yes','no'].includes(objective.value)) reasons.push('missing_objective_evidence');
  if(present(destination)&&!['yes','no'].includes(destination.value)) reasons.push('missing_destination_evidence');
  if(present(technical)&&!['yes','no'].includes(technical.value)) unknowns.push('technical feasibility unresolved');
  if(present(gap)&&gap.value!=='differentiated') reasons.push('missing_gap_evidence');
  if(present(reader)&&reader.value!=='distinct') reasons.push('missing_reader_value');
  if(intent.value==='unknown') reasons.push('missing_intent');
  if(present(intent)&&!['informational','commercial','transactional','navigational','mixed']
      .includes(intent.value)) reasons.push('missing_intent');
  if(clusterMismatch) reasons.push('keyword_cluster_conflict');
  if(!competitors.length) reasons.push('missing_gap_evidence');
  if(!present(inventory)||inventory.value!=='complete') reasons.push('incomplete_content_inventory');
  if(overlap.value==='unknown') unknowns.push('existing content overlap unknown');
  if(!['high','medium','low'].includes(commercial.value)) unknowns.push('commercial relevance unresolved');
  if(overlap.value==='substantial') unknowns.push('substantial existing content overlap requires review');
  if(geography && !present(geography)) reasons.push('unknown_geography');
  if(geography && present(geography) && !['yes','no'].includes(geography.value)) reasons.push('unknown_geography');
  if(!present(technical)||!present(overlap)||!present(commercial)) unknowns.push('technical, overlap, or commercial evidence unavailable');
  if(snapshot.performanceClaim && !sourceList(snapshot.performanceClaim.evidenceRefs,scope).length) {
    reasons.push('unsupported_metric_unverified'); unknowns.push('performance metric unverified');
  }
  evidenceReasons(facts,reasons);
  if(competitors.some((x)=>x.evidence.state==='conflicted')) reasons.push('conflicting_evidence');
  if(competitors.some((x)=>x.evidence.state==='stale')) reasons.push('stale_evidence');
  const disqualifiers=[];
  if(audience.state==='current'&&audience.value==='no') disqualifiers.push('audience_mismatch');
  if(objective.state==='current'&&objective.value==='no') disqualifiers.push('objective_mismatch');
  if(destination.state==='current'&&destination.value==='no') disqualifiers.push('destination_not_owned');
  if(technical.state==='current'&&technical.value==='no') disqualifiers.push('technical_infeasible');
  if(geography?.state==='current'&&geography.value==='no') disqualifiers.push('audience_mismatch');
  if(overlap.state==='current'&&overlap.value==='substantial' && gap.value!=='differentiated')
    disqualifiers.push('substantial_overlap');
  const materiallyMissing=reasons.some((r)=>r.startsWith('missing_')||['incomplete_content_inventory',
    'unknown_geography','stale_evidence','conflicting_evidence','keyword_cluster_conflict'].includes(r))
    || unknowns.some((x)=>x!=='performance metric unverified')
    || facts.some((item)=>item.state==='policy_unknown'||item.state==='future_dated');
  const decision=disqualifiers.length?'rejected':materiallyMissing?'needs_review':'qualified';
  const priority=decision==='qualified' ? commercial.value==='high'&&reader.value==='distinct'&&gap.value==='differentiated'
    ? 'high' : commercial.value==='low'?'low':'medium' : undefined;
  const evidenceReliability=competitors.some((x)=>!['high','authoritative'].includes(x.sourceQuality))
    && reliability(facts)==='strong'?'limited':reliability(facts);
  const evidenceRefs=collectEvidence({facts:f,supportingKeywords:snapshot.supportingKeywords,
    competitorPages:snapshot.competitorPages},scope);
  if(decision==='needs_review'&&!unknowns.length) unknowns.push('required evidence missing, stale, or conflicting');
  const reasonCodes=reasonSort([...disqualifiers,...reasons,
    ...(decision==='qualified'?['qualified_evidence']:decision==='needs_review'?['needs_review_evidence']:[])]);
  return { artifactType:'atlas.organic_qualification',evidenceRefs,
    payload:{objectiveRef:scope.objectiveRef,ownedSiteId:snapshot.ownedSiteId,
      proposedDestination:snapshot.proposedDestination,topic:snapshot.topic,audience:snapshot.audience,
      readerTask:snapshot.readerTask||'unknown',
      primaryKeyword:keyword.value||'unknown',supportingKeywords:cluster.map((x)=>x.term),
      intent:intent.value||'unknown',overlap:overlap.value||'unknown',
      competitiveGap:gap.value||'unknown',readerValue:reader.value||'unknown',
      commercialRationale:snapshot.commercialRationale||'unknown',decision,reasonCodes,
      ...(priority?{priority}:{}),
      evidenceReliability,unknowns,keywordCluster:cluster.map((x)=>({term:x.term,relation:x.relation,
      readerTask:x.readerTask||'unknown',evidenceRefs:x.evidence.evidenceRefs})),
      competitorObservations:competitors.map((x)=>({url:x.url,coverage:x.coverage,
        unansweredQuestions:x.unansweredQuestions,sourceQuality:x.sourceQuality,
        evidenceRefs:x.evidence.evidenceRefs})),
      inventoryCoverage:inventory.value||'unknown',geographyFit:geography?.value||'not_applicable',
      limitations:['Competitive gaps describe only the supplied, dated pages; no ranking or market-wide coverage is inferred.'],
      assessments:{audience,objective,destination,intent,keyword,gap,reader,commercial,technical,
        overlap,inventory,...(geography?{geography}:{})},
      performanceMetrics:snapshot.performanceClaim ? {state:'unknown',reason:'unsupported source'} : {state:'not_observed'},
    },established:[`organic decision: ${decision}`],unknowns};
}
function technicalField(state,value,evidenceRefs=[]) {return {state,value,evidenceRefs};}
function reviewTechnicalSeo(snapshot,scope,now,policy) {
  if(snapshot.kind!=='technical'||snapshot.tenantId!==scope.tenantId||snapshot.missionId!==scope.missionId)
    fail('snapshot_scope_invalid');
  const source=sourceList(snapshot.evidenceRefs,scope);
  const status=sourceStatus(source,'technical',scope,now,policy);
  const good=status==='current';
  const http=Number.isInteger(snapshot.httpStatus)?snapshot.httpStatus:null;
  const html=typeof snapshot.html==='string'?snapshot.html:'';
  const legacy=good&&http!=null ? parseMetaAndTechnical(html,snapshot.requestedUrl,{status:http,loadMs:0}) : [];
  const has=(id)=>legacy.some((finding)=>finding.id===id);
  const match=(regex)=>html.match(regex)?.[1]?.trim()||null;
  const title=match(/<title[^>]*>([^<]*)<\/title>/i);
  const description=match(/<meta[^>]+name=["']description["'][^>]+content=["']([^"']*)["']/i);
  const canonical=match(/<link[^>]+rel=["']canonical["'][^>]+href=["']([^"']+)["']/i);
  const noindex=/\bnoindex\b/i.test(snapshot.robotsDirective||'')||/\bnoindex\b/i.test(html.match(/<meta[^>]+name=["']robots["'][^>]+>/i)?.[0]||'');
  const robotsObserved=typeof snapshot.robotsDirective==='string';
  const sitemapObserved=snapshot.sitemapStatus!=null;
  const links=Array.isArray(snapshot.internalLinks)?snapshot.internalLinks:[];
  const available=good&&http!=null&&http>=200&&http<400;
  const accessibility=good&&http!=null?technicalField(available?'confirmed':'blocked',http,source)
    :technicalField('unknown',null,[]);
  const crawlability=good&&available&&robotsObserved
    ?technicalField(snapshot.robotsDirective==='disallow'?'blocked':'observed',snapshot.robotsDirective,source)
    :technicalField('unknown',null,[]);
  const indexability=good&&available&&robotsObserved&&snapshot.robotsDirective!=='disallow'
    ?technicalField(noindex?'blocked':canonical&&canonical!==snapshot.requestedUrl?'contradicted':'observed',
      noindex?'noindex':canonical||'no canonical declaration',source)
    :technicalField('unknown',null,[]);
  const indexingEvidence=sourceList(snapshot.indexingEvidence?.evidenceRefs,scope);
  const indexing=sourceStatus(indexingEvidence,'live_verification',scope,now,policy)==='historical_only'
    && snapshot.indexingEvidence?.status==='indexed'
    && indexingEvidence.some((e)=>e.sourceType==='authorized_index_status'
      && e.checkProvenance==='independently_checked'&&e.classification==='observed')
    ?{...technicalField('confirmed','indexed',indexingEvidence),
      observedAt:indexingEvidence.at(-1).observedAt,validity:'point_in_time_only'}
    :technicalField('unknown',null,indexingEvidence);
  const findings=[];
  if(good&&http!=null&&http>=400) findings.push({code:'http_unavailable',severity:'blocking',evidenceRefs:source});
  if(good&&has('seo_missing_title')) findings.push({code:'missing_title',severity:'advisory',evidenceRefs:source});
  if(good&&has('seo_missing_description')) findings.push({code:'missing_description',severity:'advisory',evidenceRefs:source});
  if(good&&canonical&&canonical!==snapshot.requestedUrl) findings.push({code:'canonical_conflict',severity:'blocking',evidenceRefs:source});
  if(good&&noindex) findings.push({code:'noindex',severity:'blocking',evidenceRefs:source});
  const unknowns=[];
  if(!good) unknowns.push(`technical evidence ${status}`);
  if(!robotsObserved) unknowns.push('crawlability not established');
  if(indexability.state==='unknown') unknowns.push('indexability not established');
  if(indexing.state==='unknown') unknowns.push('indexing not established');
  return {artifactType:'atlas.technical_seo_finding',evidenceRefs:collectEvidence(snapshot,scope),
    payload:{objectiveRef:scope.objectiveRef,ownedSiteId:snapshot.ownedSiteId,
      requestedUrl:snapshot.requestedUrl,availability:accessibility,
      title:good?technicalField(title?'observed':'blocked',title,source):technicalField('unknown',null,[]),
      description:good?technicalField(description?'observed':'blocked',description,source):technicalField('unknown',null,[]),
      canonical:good&&canonical?technicalField(canonical===snapshot.requestedUrl?'observed':'contradicted',canonical,source)
        :technicalField('unknown',null,[]),
      robots:robotsObserved&&good?technicalField('observed',snapshot.robotsDirective,source):technicalField('unknown',null,[]),
      sitemap:sitemapObserved&&good?technicalField('observed',snapshot.sitemapStatus,source):technicalField('unknown',null,[]),
      internalLinks:good&&Array.isArray(snapshot.internalLinks)?technicalField('observed',links,source):technicalField('unknown',null,[]),
      crawlability,indexability,indexing,findings,unknowns,limitations:[],
      sourceFreshness:status,snapshotDigest:scope.snapshotDigest},
    established:findings.map((x)=>x.code),unknowns};
}
function qualifyEarnedLink(snapshot,scope,now,policy) {
  if(snapshot.kind!=='earned_link'||snapshot.tenantId!==scope.tenantId||snapshot.missionId!==scope.missionId)
    fail('snapshot_scope_invalid');
  const f=snapshot.facts||{};
  const topical=inspectFact(f.topicalFit,'editorial_policy',scope,now,policy);
  const audience=inspectFact(f.audienceFit,'editorial_policy',scope,now,policy);
  const editorial=inspectFact(f.editorialControl,'editorial_policy',scope,now,policy);
  const payment=inspectFact(f.paymentTerms,'placement_terms',scope,now,policy);
  const destination=inspectFact(f.destinationFit,'owned_site',scope,now,policy);
  const contribution=inspectFact(f.contributionValue,'editorial_policy',scope,now,policy);
  const spam=inspectFact(f.spamScheme,'editorial_policy',scope,now,policy);
  const conflict=inspectFact(f.conflictOfInterest,'editorial_policy',scope,now,policy);
  const facts=[topical,audience,editorial,payment,destination,contribution,spam,conflict];
  const reasons=[];const unknowns=[];const reject=[];
  if(payment.state==='current'&&payment.value==='paid') reject.push('purchased_link');
  if(spam.state==='current') for(const [value,code] of [['deceptive','deceptive_placement'],
    ['link_farm','link_farm'],['bulk_spam','bulk_spam']]) if(spam.value===value) reject.push(code);
  if(audience.state==='current'&&audience.value==='no') reject.push('audience_mismatch');
  if(topical.state==='current'&&topical.value==='no') reject.push('audience_mismatch');
  if(destination.state==='current'&&destination.value==='no') reject.push('destination_not_owned');
  if(!present(editorial)||editorial.value!=='genuine') reasons.push('missing_editorial_control');
  if(!present(payment)||['unknown','conflicted'].includes(payment.value)) reasons.push('unknown_payment_terms');
  if(conflict.value==='material') reasons.push('conflicting_evidence');
  if(!present(topical)||!present(audience)||!present(contribution)||!present(destination)) reasons.push('missing_publication_fit');
  evidenceReasons(facts,reasons);
  const decision=reject.length?'rejected':reasons.length||facts.some((x)=>x.state!=='current')?'needs_review':'qualified';
  if(decision==='needs_review') unknowns.push('publication legitimacy, payment, fit, or freshness unresolved');
  const evidenceRefs=collectEvidence({facts:f},scope);
  const reasonCodes=reasonSort([...reject,...reasons,
    ...(decision==='qualified'?['qualified_evidence']:decision==='needs_review'?['needs_review_evidence']:[])]);
  return {artifactType:'atlas.publication_qualification',evidenceRefs,
    payload:{objectiveRef:scope.objectiveRef,publicationUrl:snapshot.publicationUrl,
      sectionUrl:snapshot.sectionUrl,publicationAudience:snapshot.publicationAudience,
      topicalFit:topical.value||'unknown',audienceFit:audience.value||'unknown',
      proposedContribution:snapshot.proposedContribution,targetUrl:snapshot.targetUrl,
      destinationRationale:snapshot.destinationRationale,commercialRationale:snapshot.commercialRationale,
      editorialControlEvidence:editorial.evidenceRefs,editorialPolicies:snapshot.editorialPolicies||[],
      paymentTerms:payment.value||'unknown',spamChecks:reject,
      conflictAssessment:conflict.value||'unknown',decision,reasonCodes,
      ...(decision==='qualified'?{priority:snapshot.commercialValue==='high'?'high':'medium'}:{}),
      evidenceReliability:reliability(facts),unknowns,limitations:snapshot.limitations||[],
      contactVerification:'not_performed',
      assessments:{topical,audience,editorial,payment,destination,contribution,spam,conflict}},
    established:[`publication decision: ${decision}`],unknowns};
}
module.exports={FRESHNESS_POLICY,sourceStatus,collectEvidence,qualifyOrganic,reviewTechnicalSeo,qualifyEarnedLink};
