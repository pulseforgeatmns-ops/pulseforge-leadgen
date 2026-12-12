'use strict';

// PLAN-010 v1 payload contracts. Validation is deliberately local: it grants
// no mission transition, external execution, or specialist capability.
const { DIGEST, instant, canonical } = require('./atlasCanonicalContracts');
const REF_FIELDS = ['tenantId', 'missionId', 'logicalId', 'physicalId', 'artifactType', 'version', 'digest', 'inputRefs'];
function fail(code) { const error = new Error(`atlas_contract_${code}`); error.code = `atlas_contract_${code}`; throw error; }
function obj(value, name) { if (!value || typeof value !== 'object' || Array.isArray(value)) fail(`${name}_object_required`); return value; }
function str(value, name) { if (typeof value !== 'string' || !value.trim()) fail(`${name}_required`); return value; }
function arr(value, name) { if (!Array.isArray(value)) fail(`${name}_array_required`); return value; }
function en(value, name, options) { if (!options.includes(value)) fail(`${name}_enum_invalid`); return value; }
function bool(value, name) { if (typeof value !== 'boolean') fail(`${name}_boolean_required`); }
function ref(value, scope, name) {
  obj(value, name);
  for (const field of REF_FIELDS) if (value[field] == null) fail(`${name}_${field}_missing`);
  if (value.tenantId !== scope.tenantId || value.missionId !== scope.missionId) fail(`${name}_scope_invalid`);
  if (!Number.isSafeInteger(value.version) || value.version < 1 || !DIGEST.test(value.digest)) fail(`${name}_invalid`);
  if (!Array.isArray(value.inputRefs)) fail(`${name}_input_refs_invalid`);
  if (value.version > 1 && !value.parent) fail(`${name}_parent_missing`);
  if (value.version === 1 && value.parent != null) fail(`${name}_parent_invalid`);
  return value;
}
function refs(values, scope, name) { arr(values, name).forEach((value) => ref(value, scope, name)); }
function evidence(value, scope, name = 'evidence') {
  obj(value, name);
  for (const field of ['tenantId','missionId','evidenceId','claimId','sourceType','sourceUrlOrAuthorizedRef']) str(value[field], `${name}_${field}`);
  if (value.tenantId !== scope.tenantId || value.missionId !== scope.missionId) fail(`${name}_scope_invalid`);
  instant(value.observedAt); instant(value.recordedAt);
  en(value.classification, `${name}_classification`, ['observed','inferred','unknown']);
  en(value.checkProvenance, `${name}_check`, ['source_reported','independently_checked','check_unavailable','not_checked']);
  arr(value.limitations, `${name}_limitations`);
}
function evidences(values, scope, name) { arr(values, name).forEach((value) => evidence(value, scope, name)); }
function coverage(value, scope, name) {
  obj(value, name); en(value.status, `${name}_status`, ['complete','partial','not_performed','source_unavailable','conflicted']);
  str(value.reason, `${name}_reason`); evidences(value.evidenceRefs, scope, `${name}_evidence`);
  if (value.status === 'complete' && value.evidenceRefs.length === 0) fail(`${name}_complete_without_evidence`);
}
function period(value) { obj(value, 'period'); instant(value.start); instant(value.end);
  if (Date.parse(value.end) <= Date.parse(value.start)) fail('period_order_invalid');
  str(value.timezone, 'period_timezone'); str(value.sourceWindowDefinition, 'period_source_window'); }
function metric(value, scope) {
  obj(value, 'metric'); en(value.state, 'metric_state', ['measured_nonzero','measured_zero','unknown','unavailable','not_observed']);
  str(value.unit, 'metric_unit'); evidences(value.sourceRefs, scope, 'metric_sources');
  if (value.period) period(value.period);
  if (value.state === 'measured_nonzero' || value.state === 'measured_zero') {
    if (!value.period) fail('metric_period_missing'); str(value.definitionId, 'metric_definition');
    if (!Number.isFinite(value.value) || value.value < 0 || (value.state === 'measured_zero' ? value.value !== 0 : value.value === 0))
      fail('metric_value_invalid');
    if (value.sourceRefs.length === 0) fail('metric_source_missing');
  } else { str(value.reason, 'metric_reason'); if ('value' in value) fail('metric_unknown_has_value'); }
}
function claimCheck(value, scope) {
  obj(value, 'claim_check'); str(value.claimId, 'claim_id');
  en(value.checkProvenance, 'check_provenance', ['source_reported','independently_checked','check_unavailable','not_checked']);
  en(value.verdict, 'claim_verdict', ['confirmed','contradicted','unknown']);
  str(value.method, 'claim_method'); evidences(value.evidenceRefs, scope, 'claim_evidence');
  arr(value.limitations, 'claim_limitations');
  if (value.checkProvenance === 'independently_checked') {
    instant(value.checkedAt); if (value.evidenceRefs.length === 0) fail('claim_check_evidence_missing');
  } else if (value.verdict === 'confirmed') fail('claim_unchecked_confirmed');
}
function required(p, spec, scope) {
  for (const [key, kind] of Object.entries(spec)) {
    const v = p[key];
    if (kind === 'string') str(v, key);
    else if (kind === 'array') arr(v, key);
    else if (kind === 'object') obj(v, key);
    else if (kind === 'ref') ref(v, scope, key);
    else if (kind === 'refs') refs(v, scope, key);
    else if (kind === 'evidence') evidences(v, scope, key);
    else if (kind === 'instant') instant(v);
    else if (kind === 'metric') metric(v, scope);
    else if (kind === 'period') period(v);
    else fail('validator_definition_invalid');
  }
}
const SCHEMAS = Object.freeze({
  'max.objective': { objective:'string' },
  'max.external_result_claim': { kind:'string',subjectRef:'ref',claimedUrl:'string',reportedAt:'instant',
    reporter:'string',sourceEvidenceRefs:'evidence',limitations:'array' },
  'atlas.evidence': { claim:'string' }, // Internal sourced-evidence artifact; source detail is in evidenceRefs.
  'atlas.organic_qualification': { objectiveRef:'ref',ownedSiteId:'string',proposedDestination:'string',topic:'string',
    audience:'string',primaryKeyword:'string',supportingKeywords:'array',intent:'string',overlap:'string',
    competitiveGap:'string',readerValue:'string',commercialRationale:'string',decision:'string',reasonCodes:'array',
    evidenceReliability:'string',unknowns:'array' },
  'atlas.technical_seo_finding': { objectiveRef:'ref',ownedSiteId:'string',requestedUrl:'string',
    availability:'object',title:'object',description:'object',canonical:'object',robots:'object',
    sitemap:'object',internalLinks:'object',crawlability:'object',indexability:'object',
    indexing:'object',findings:'array',unknowns:'array',limitations:'array',snapshotDigest:'string' },
  'atlas.content_brief': { qualificationRef:'ref',objectiveRef:'ref',audience:'string',topic:'string',
    primaryKeyword:'string',supportingKeywords:'object',intent:'string',competitiveGaps:'object',
    existingContentOverlap:'string',editorialAngle:'string',readerValue:'string',commercialRationale:'string',
    internalLinks:'object',proposedTitle:'string',proposedMetadata:'object',intendedSiteId:'string',
    intendedPath:'string',technicalConstraints:'array',qualificationRationale:'string',uncertainties:'array',limitations:'array' },
  'paige.article_draft': { briefRef:'ref',objectiveRef:'ref',title:'string',body:'string',headings:'array',
    metadata:'object',sourceRefs:'evidence',internalLinks:'array',unresolvedClaims:'array',editorialLimitations:'array',completion:'string' },
  'atlas.seo_review': { draftRef:'ref',briefRef:'ref',assessment:'string',evaluatedDimensions:'array',findings:'array',limitations:'array' },
  'paige.finding_dispositions': { reviewRef:'ref',items:'array' },
  'max.seo_review_applicability_decision': { runtimeOwner:'string',originalDraftRef:'ref',
    previousDraftRef:'ref',revisedDraftRef:'ref',reviewRef:'ref',classification:'string',
    comparisonProfile:'string',stepDiff:'object',cumulativeDiff:'object',
    nonmaterialRationale:'string',decisionId:'string',authorizationRef:'string',
    authorizedBy:'string',decidedAt:'instant',evidenceRefs:'evidence',auditEventRef:'ref' },
  'atlas.publication_qualification': { objectiveRef:'ref',publicationUrl:'string',sectionUrl:'string',
    publicationAudience:'string',topicalFit:'string',audienceFit:'string',proposedContribution:'string',
    targetUrl:'string',destinationRationale:'string',commercialRationale:'string',editorialControlEvidence:'evidence',
    editorialPolicies:'array',paymentTerms:'string',spamChecks:'array',conflictAssessment:'string',decision:'string',
    reasonCodes:'array',evidenceReliability:'string',unknowns:'array',limitations:'array' },
  'scout.verified_contact': { kind:'string',qualificationRef:'ref',professionalRouteRef:'string',
    routeEvidence:'evidence',verification:'string',verifiedAt:'instant',investigationCoverage:'object',limitations:'array' },
  'paige.outreach_pitch': { qualificationRef:'ref',contactRef:'ref',recipientRef:'ref',publicationUrl:'string',
    targetUrl:'string',subject:'string',body:'string',cta:'string',personalizationRationale:'string',
    claimEvidenceRefs:'evidence',limitations:'array' },
  'paige.editorial_contribution': { qualificationRef:'ref',kind:'string',audience:'string',readerValue:'string',
    fullContentOrResourceRef:'string',claimEvidenceRefs:'evidence',limitations:'array' },
  'emmett.prepared_item': { qualificationRef:'ref',contactRef:'ref',pitchRef:'ref',recipientRef:'ref',senderRef:'ref',
    exactCopyDigest:'string',targetUrl:'string',authorizationRef:'ref',restrictions:'array',status:'string' },
  'emmett.safety_assessment': { preparationRef:'ref',assessedAt:'instant',infrastructure:'string',capacity:'string',
    pacing:'string',governorObservation:'string',restrictions:'array',blockingReasons:'array' },
  'max.approval_decision': { kind:'string',packageRef:'ref',expectedPackageDigest:'string',decision:'string',approverId:'string',decidedAt:'instant' },
  'atlas.organic_page_verification': { articleRef:'ref',publicationClaimRef:'ref',requestedUrl:'string',headings:'array',
    robots:'array',internalLinks:'array',accessibility:'object',crawlability:'object',indexability:'object',
    indexing:'object',contradictions:'array' },
  'atlas.earned_link_verification': { qualificationRef:'ref',placementClaimRef:'ref',claimedSourceUrl:'string',
    intendedTargetUrl:'string',linkPresence:'object',relAttributes:'array',redirectChain:'array',contradictions:'array' },
  'atlas.search_visibility_observation': { pageRef:'ref',queryOrCluster:'string',source:'string',period:'period',
    position:'metric',impressions:'metric',clicks:'metric',ctr:'metric',comparabilityKey:'string',limitations:'array' },
  'rex.outcome_observation': { subjectRef:'ref',kind:'string',canonicalPageOrTarget:'string',source:'string',period:'period',
    sessions:'metric',qualifiedActivity:'metric',conversions:'array',commercialOutcomes:'array',
    completeness:'string',unknownFields:'array',limitations:'array' },
  'atlas.learning_recommendation': { objectiveRef:'ref',author:'string',level:'string',statement:'string',
    supportingRefs:'refs',contradictingRefs:'refs',alternativeExplanations:'array',confidence:'string',effect:'string' },
  'max.mission_audit_event': { id:'string',tenantId:'string',missionId:'string',runtimeOwner:'string',actor:'string',
    kind:'string',at:'instant',relatedRefs:'refs',evidenceRefs:'evidence',resultOrDecision:'string',reason:'string' },
  'max.recipient_identity': { route:'string' }, 'max.sender_identity': { route:'string' },
  'max.contact_authorization': { status:'string' },
});
const OWNERS = Object.freeze({
  'max.objective':['max'], 'atlas.evidence':['atlas'],
  'max.external_result_claim':['max'],
  'atlas.organic_qualification':['atlas'], 'atlas.content_brief':['atlas'],
  'atlas.technical_seo_finding':['atlas'],
  'paige.article_draft':['paige'], 'atlas.seo_review':['atlas'],
  'paige.finding_dispositions':['paige'], 'atlas.publication_qualification':['atlas'],
  'max.seo_review_applicability_decision':['max'],
  'scout.verified_contact':['scout'], 'paige.outreach_pitch':['paige'],
  'paige.editorial_contribution':['paige'], 'emmett.prepared_item':['emmett'],
  'emmett.safety_assessment':['emmett'], 'max.approval_decision':['max'],
  'atlas.organic_page_verification':['atlas'], 'atlas.earned_link_verification':['atlas'],
  'atlas.search_visibility_observation':['atlas'], 'rex.outcome_observation':['rex'],
  'atlas.learning_recommendation':['atlas','rex'], 'max.mission_audit_event':['max'],
  'max.recipient_identity':['max'], 'max.sender_identity':['max'],
  'max.contact_authorization':['max'], 'atlas.publication_package':['max'],
  'atlas.outreach_package':['max'],
});
const ENUMS = Object.freeze({
  'max.external_result_claim': { kind:['organic_publication','earned_placement'] },
  'atlas.organic_qualification': { decision:['qualified','rejected','needs_review'] },
  'atlas.publication_qualification': { decision:['qualified','rejected','needs_review'],
    paymentTerms:['unpaid_observed','paid','unknown','conflicted'] },
  'paige.article_draft': { completion:['complete','partial','blocked'] },
  'atlas.seo_review': { assessment:['clear','advisory_only','blocking','partial'] },
  'scout.verified_contact': { kind:['named_person','official_publication_route'],verification:['verified','unverified','conflicted','stale'] },
  'paige.editorial_contribution': { kind:['guest_article','resource','other_editorial_asset'] },
  'emmett.prepared_item': { status:['prepared','partial','blocked'] },
  'emmett.safety_assessment': { governorObservation:['proceed','slow','pause','emergency','unknown'] },
  'max.approval_decision': { kind:['publication','outreach'],
    decision:['approved_for_internal_handoff','declined'] },
  'rex.outcome_observation': { kind:['organic','referral'],completeness:['complete_for_scope','partial','unavailable'] },
  'atlas.learning_recommendation': { author:['atlas','rex'],level:['observation','correlation','inference','hypothesis',
    'validated_finding','recommendation'],effect:['advisory_only'] },
  'max.mission_audit_event': { runtimeOwner:['amo'] },
  'max.contact_authorization': { status:['authorized_for_preparation','denied','unknown'] },
});
function validate(type, payload, scope) {
  const schema = SCHEMAS[type]; if (!schema) fail('artifact_type_unknown');
  const p = obj(payload, 'payload'); required(p, schema, scope);
  for (const [field, values] of Object.entries(ENUMS[type] || {})) en(p[field], field, values);
  if (type === 'atlas.content_brief') {
    for (const name of ['supportingKeywords','competitiveGaps','internalLinks']) {
      arr(p[name].items, `${name}_items`); coverage(p[name].coverage, scope, `${name}_coverage`);
      if (p[name].items.length === 0 && p[name].coverage.status !== 'complete' && !p[name].coverage.reason)
        fail(`${name}_empty_reason_missing`);
    }
    str(p.proposedMetadata.description, 'metadata_description');
    p.supportingKeywords.items.forEach((item) => str(item, 'supporting_keyword'));
    for (const gap of p.competitiveGaps.items) { obj(gap, 'competitive_gap');
      str(gap.pageUrl, 'competitive_page'); str(gap.gap, 'competitive_gap'); }
    for (const link of p.internalLinks.items) { obj(link, 'brief_internal_link');
      str(link.url, 'brief_internal_link_url'); str(link.context, 'brief_internal_link_context'); }
  }
  if (type === 'paige.article_draft') {
    str(p.metadata.title, 'metadata_title'); str(p.metadata.description, 'metadata_description');
    for (const heading of p.headings) { obj(heading, 'heading');
      if (!Number.isSafeInteger(heading.level) || heading.level < 1 || heading.level > 6) fail('heading_level_invalid');
      str(heading.text, 'heading_text'); }
    for (const link of p.internalLinks) { obj(link, 'internal_link');
      str(link.href, 'internal_link_href'); str(link.anchor, 'internal_link_anchor'); }
  }
  if (type === 'scout.verified_contact') {
    coverage(p.investigationCoverage, scope, 'investigation_coverage');
    if (p.kind === 'named_person') {
      for (const field of ['name','role','affiliation']) str(p[field], field);
      for (const field of ['identityEvidence','roleEvidence','affiliationEvidence']) evidences(p[field], scope, field);
      if (p.verification === 'verified' && ['identityEvidence','roleEvidence','affiliationEvidence','routeEvidence']
        .some((field) => p[field].length === 0)) fail('contact_verified_evidence_missing');
    } else {
      str(p.publicationUrl, 'publication_url'); str(p.editorialPurpose, 'editorial_purpose');
      evidences(p.controlEvidence, scope, 'control_evidence'); evidences(p.purposeEvidence, scope, 'purpose_evidence');
      if ('name' in p) fail('official_route_has_person_identity');
      if (p.verification === 'verified' && ['controlEvidence','purposeEvidence','routeEvidence']
        .some((field) => p[field].length === 0)) fail('official_route_verified_evidence_missing');
    }
  }
  if (type === 'atlas.seo_review') {
    for (const dimension of p.evaluatedDimensions) { obj(dimension, 'dimension');
      str(dimension.name, 'dimension_name'); str(dimension.conclusion, 'dimension_conclusion');
      evidences(dimension.evidenceRefs, scope, 'dimension_evidence'); arr(dimension.unknowns, 'dimension_unknowns'); }
    for (const finding of p.findings) { obj(finding, 'finding'); str(finding.id, 'finding_id');
      ref(finding.reviewedDraftRef, scope, 'reviewed_draft');
      if (finding.reviewedDraftRef.physicalId !== p.draftRef.physicalId
          || finding.reviewedDraftRef.digest !== p.draftRef.digest) fail('finding_wrong_draft');
      en(finding.severity, 'finding_severity', ['blocking','advisory']);
      for (const key of ['component','requirement','reasonCode','explanation','recommendedRemedy','resolutionCriterion']) str(finding[key], key);
      evidences(finding.evidenceRefs, scope, 'finding_evidence'); }
  }
  if (type === 'paige.finding_dispositions') {
    for (const item of p.items) { obj(item, 'disposition'); ref(item.reviewedDraftRef, scope, 'reviewed_draft');
      str(item.findingId, 'finding_id'); str(item.rationale, 'disposition_rationale'); instant(item.decidedAt);
      en(item.decision, 'disposition', ['addressed','accepted_as_is','declined','unresolved','superseded_by_new_review']);
      en(item.actor, 'disposition_actor', ['paige']); arr(item.remainingUncertainty, 'remaining_uncertainty'); }
  }
  if(type==='max.seo_review_applicability_decision'){
    if(p.runtimeOwner!=='amo'||p.classification!=='cosmetic'||p.authorizedBy!=='max'
        ||p.comparisonProfile!=='PF-ATLAS-COSMETIC-DIFF-v1'
        ||p.protectedFieldsUnchanged!==true||p.seoClaimsAndFindingsUnchanged!==true)
      fail('applicability_decision_invalid');
    if(p.previousDecisionRef) ref(p.previousDecisionRef,scope,'previous_decision');
    for(const name of ['stepDiff','cumulativeDiff']){
      arr(p[name].operations,`${name}_operations`);
      if(!DIGEST.test(p[name].fromDigest)||!DIGEST.test(p[name].toDigest)
          ||!DIGEST.test(p[name].approvedTypoLexiconDigest))fail(`${name}_digest_invalid`);
    }
  }
  if (type === 'atlas.publication_qualification') {
    if (p.decision === 'qualified' && ['paid','unknown','conflicted'].includes(p.paymentTerms))
      fail('publication_payment_not_clear');
  }
  if (type === 'atlas.organic_page_verification') for (const key of ['accessibility','crawlability','indexability','indexing']) claimCheck(p[key], scope);
  if (type === 'atlas.earned_link_verification') claimCheck(p.linkPresence, scope);
  if (type === 'atlas.search_visibility_observation' && p.sampledPresence) claimCheck(p.sampledPresence, scope);
  if (type === 'rex.outcome_observation') {
    for (const c of p.conversions) { obj(c, 'conversion'); str(c.definitionId, 'conversion_definition');
      metric(c.count, scope); str(c.attributionMethod, 'attribution_method'); arr(c.limitations, 'conversion_limitations'); }
    for (const c of p.commercialOutcomes) { obj(c, 'commercial_outcome'); str(c.kind, 'outcome_kind');
      metric(c.value, scope); str(c.attributionMethod, 'attribution_method'); arr(c.limitations, 'outcome_limitations'); }
  }
  if (type === 'atlas.learning_recommendation') {
    if (p.supportingRefs.length === 0) fail('learning_support_missing');
    if (p.level === 'validated_finding' && p.contradictingRefs.length > 0)
      fail('learning_validation_conflicted');
  }
  if (type === 'emmett.safety_assessment') bool(p.isFutureSendAuthorization, 'future_send_authorization');
  if (type === 'emmett.safety_assessment' && p.isFutureSendAuthorization !== false) fail('future_send_authorization_forbidden');
  if (type === 'max.mission_audit_event' && (p.tenantId !== scope.tenantId || p.missionId !== scope.missionId)) fail('audit_scope_invalid');
  if (type === 'max.approval_decision' && !DIGEST.test(p.expectedPackageDigest)) fail('approval_digest_invalid');
  if (type === 'emmett.prepared_item' && !DIGEST.test(p.exactCopyDigest)) fail('copy_digest_invalid');
  if (type === 'emmett.prepared_item' && p.exactCopyDigest !== p.pitchRef.digest) fail('copy_digest_mismatch');
  if (type === 'atlas.organic_qualification' || type === 'atlas.publication_qualification') {
    if (p.decision === 'qualified' && !p.priority) fail('qualified_priority_missing');
    if (p.decision === 'needs_review' && p.unknowns.length === 0) fail('needs_review_unknowns_missing');
    if (p.reasonCodes.length === 0) fail('qualification_reason_missing');
    if (type === 'atlas.organic_qualification' && p.decision === 'qualified'
        && !(scope.evidence || []).length) fail('organic_qualification_evidence_missing');
    if (type === 'atlas.publication_qualification' && p.decision === 'qualified'
        && p.editorialControlEvidence.length === 0) fail('editorial_control_evidence_missing');
    if (p.assessments) for (const [name,assessment] of Object.entries(obj(p.assessments,'assessments'))) {
      obj(assessment,`${name}_assessment`); str(assessment.category,`${name}_category`);
      en(assessment.state,`${name}_freshness`,['current','missing','policy_unknown','unknown',
        'future_dated','stale','conflicted']);
      evidences(assessment.evidenceRefs,scope,`${name}_evidence`);
      if (assessment.state==='current' && assessment.evidenceRefs.length===0)
        fail(`${name}_current_without_evidence`);
    }
  }
  if (type === 'atlas.technical_seo_finding') {
    for (const field of ['availability','title','description','canonical','robots','sitemap',
      'internalLinks','crawlability','indexability','indexing']) {
      en(p[field].state,`${field}_state`,['observed','confirmed','blocked','contradicted','unknown','unavailable']);
      evidences(p[field].evidenceRefs,scope,`${field}_evidence`);
      if (['observed','confirmed','blocked','contradicted'].includes(p[field].state)
          && p[field].evidenceRefs.length===0) fail(`${field}_evidence_missing`);
    }
    if (!DIGEST.test(p.snapshotDigest)) fail('technical_snapshot_digest_invalid');
  }
  // Every embedded exact input reference must appear in this version's input set.
  const inputRefs = scope.dependencies || [];
  const visit = (value, key = '') => {
    if (!value || typeof value !== 'object') return;
    if (key.endsWith('Ref') && value.physicalId && value.digest) {
      ref(value, scope, key);
      if (!inputRefs.some((r) => r.physicalId === value.physicalId && r.digest === value.digest)) fail(`${key}_dependency_missing`);
      return;
    }
    if (Array.isArray(value)) value.forEach((v) => visit(v));
    else Object.entries(value).forEach(([k, v]) => visit(v, k));
  };
  visit(p);
  return true;
}
module.exports = { SCHEMAS, ENUMS, OWNERS, validate, evidence, metric, claimCheck };
