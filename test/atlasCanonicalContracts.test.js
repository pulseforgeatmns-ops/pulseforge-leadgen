'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const c = require('../services/atlasCanonicalContracts');
const { validate, metric, claimCheck } = require('../services/atlasArtifactValidators');

const artifact = { artifactType:'atlas.organic_qualification', createdAt:'2026-12-11T00:00:00.000Z',
  evidenceRefs:[], inputRefs:[], logicalId:'o1', missionId:'m1', parent:null,
  payload:{ topic:'Café' }, responsibleSpecialist:'atlas', schema:'atlas.artifact.v1',
  tenantId:'t1', version:1 };
const publication = { articleRef:`article@2:sha256:${'1'.repeat(64)}`,
  blockingFindingIds:[], dispositionRefs:[], internalLinks:[], kind:'publication',
  metadata:{ title:'Café guide' }, missionId:'m1',
  objectiveRef:`objective@1:sha256:${'0'.repeat(64)}`, path:'/blog/cafe',
  presentedAt:'2026-12-11T00:00:00.000Z', reviewRef:`review@1:sha256:${'2'.repeat(64)}`,
  schema:'atlas.package.v1', siteId:'site1', tenantId:'t1' };
const expectedArtifact = 'sha256:cc109895d74eda578c097d887e700ea9e680b467746ddeeadc2658a7c75c2ed9';
const expectedPackage = 'sha256:153e33e4ffba8e1f428b98e4008a99e95305c66fc9729c11e6d24e2a43a147f8';

test('accepted PLAN-010 artifact and package vectors reproduce exactly', () => {
  assert.equal(c.hashPreimage(artifact), expectedArtifact);
  assert.equal(c.hashPreimage(publication), expectedPackage);
  assert.equal(c.canonical(artifact), '{"artifactType":"atlas.organic_qualification","createdAt":"2026-12-11T00:00:00.000Z","evidenceRefs":[],"inputRefs":[],"logicalId":"o1","missionId":"m1","parent":null,"payload":{"topic":"Café"},"responsibleSpecialist":"atlas","schema":"atlas.artifact.v1","tenantId":"t1","version":1}');
});
test('independent Python SHA-256 reproduces both exact canonical byte streams', () => {
  const script = 'import sys,hashlib\ndomain=sys.argv[1].encode()\nprint("sha256:"+hashlib.sha256(domain+sys.stdin.buffer.read()).hexdigest())';
  for (const [value, domain, expected] of [[artifact,c.ARTIFACT_DOMAIN,expectedArtifact],
    [publication,c.PACKAGE_DOMAIN,expectedPackage]]) {
    const result = execFileSync('python3',['-c',script,domain], { input:c.canonical(value), encoding:'utf8' }).trim();
    assert.equal(result, expected);
  }
});
test('domain, content, package binding, ordering and physical ID separation', () => {
  assert.notEqual(c.hashPreimage({ ...artifact, schema:'atlas.package.v1' }), expectedArtifact);
  assert.notEqual(c.hashPreimage({ ...artifact, payload:{topic:'Cafe'} }), expectedArtifact);
  assert.notEqual(c.hashPreimage({ ...publication, path:'/blog/new' }), expectedPackage);
  assert.equal(c.hashPreimage({ ...artifact, physicalId:'store-1' }),
    c.hashPreimage({ ...artifact, physicalId:'store-1' }));
  const wrapper = { tenantId:'t1',missionId:'m1',logicalId:'o1',physicalId:'store-1',
    artifactType:artifact.artifactType,version:1,parent:null,dependencies:[],evidence:[],
    createdAt:artifact.createdAt,responsibleActor:'atlas',payload:artifact.payload };
  assert.equal(c.hashPreimage(c.preimage(wrapper)),
    c.hashPreimage(c.preimage({ ...wrapper, physicalId:'store-2' })));
  assert.equal(c.canonical({ z:1,a:2 }), '{"a":2,"z":1}');
  assert.notEqual(c.canonical({ a:null }), c.canonical({}));
  assert.notEqual(c.hashPreimage({ ...artifact, payload:{items:['a','b']} }),
    c.hashPreimage({ ...artifact, payload:{items:['b','a']} }));
});
test('timestamps, Unicode, number and duplicate reference constraints', () => {
  assert.equal(c.instant('2026-12-11T01:00:00+01:00'),artifact.createdAt);
  assert.notEqual(c.canonical('Café'),c.canonical('Cafe\u0301'));
  assert.equal(c.canonical(-0),'0');
  assert.throws(() => c.canonical(NaN),/invalid_number/);
  assert.throws(() => c.canonical(Infinity),/invalid_number/);
  assert.throws(() => c.canonical(Number.MAX_SAFE_INTEGER+1),/invalid_number/);
  assert.throws(() => c.canonical('\ud800'),/invalid_unicode/);
  assert.throws(() => c.sortRefs([{evidenceId:'e1'},{evidenceId:'e1'}]),/duplicate/);
});
test('metric unknown, measured zero and checked verdict remain distinct', () => {
  const scope={tenantId:'t1',missionId:'m1'};
  const source={...scope,evidenceId:'e1',claimId:'c1',sourceType:'fixture',
    sourceUrlOrAuthorizedRef:'fixture://e1',observedAt:artifact.createdAt,recordedAt:artifact.createdAt,
    classification:'observed',checkProvenance:'independently_checked',limitations:[]};
  const period={start:'2026-12-10T00:00:00.000Z',end:artifact.createdAt,
    timezone:'UTC',sourceWindowDefinition:'daily'};
  assert.doesNotThrow(() => metric({state:'measured_zero',value:0,unit:'sessions',period,
    definitionId:'d1',sourceRefs:[source]},scope));
  assert.throws(() => metric({state:'unknown',value:0,reason:'unavailable',unit:'sessions',sourceRefs:[]},scope),/unknown_has_value/);
  assert.throws(() => metric({state:'measured_nonzero',value:0,unit:'sessions',period,
    definitionId:'d1',sourceRefs:[source]},scope),/value_invalid/);
  assert.doesNotThrow(() => claimCheck({claimId:'c1',checkProvenance:'independently_checked',
    verdict:'contradicted',method:'fixture',checkedAt:artifact.createdAt,evidenceRefs:[source],limitations:[]},scope));
  assert.throws(() => claimCheck({claimId:'c1',checkProvenance:'source_reported',
    verdict:'confirmed',method:'fixture',evidenceRefs:[source],limitations:[]},scope),/unchecked_confirmed/);
});
test('all declared payload types reject missing required content', () => {
  for (const type of Object.keys(require('../services/atlasArtifactValidators').SCHEMAS)) {
    assert.throws(() => validate(type, {}, {tenantId:'t1',missionId:'m1',dependencies:[]}),
      /atlas_contract_|atlas_timestamp_invalid/, type);
  }
});
test('remaining canonical types accept scoped fixtures and reject unsafe states', () => {
  const scopeBase={tenantId:'t1',missionId:'m1'};
  const makeRef=(artifactType,id)=>({...scopeBase,logicalId:id,physicalId:id,artifactType,
    version:1,digest:`sha256:${'1'.repeat(64)}`,inputRefs:[]});
  const objective=makeRef('max.objective','objective');
  const qualification=makeRef('atlas.publication_qualification','qualification');
  const contact=makeRef('scout.verified_contact','contact');
  const article=makeRef('paige.article_draft','article');
  const claim=makeRef('max.publication_claim','claim');
  const packageRef=makeRef('atlas.publication_package','package');
  const period={start:'2026-12-10T00:00:00.000Z',end:'2026-12-11T00:00:00.000Z',
    timezone:'UTC',sourceWindowDefinition:'daily'};
  const evidence={...scopeBase,evidenceId:'e1',claimId:'c1',sourceType:'fixture',
    sourceUrlOrAuthorizedRef:'fixture://e1',observedAt:period.end,recordedAt:period.end,
    classification:'observed',checkProvenance:'independently_checked',limitations:[]};
  const check={claimId:'c1',checkProvenance:'independently_checked',verdict:'confirmed',
    method:'fixture',checkedAt:period.end,evidenceRefs:[evidence],limitations:[]};
  const unknown={state:'unknown',reason:'no source',unit:'sessions',sourceRefs:[]};
  const scope=(...dependencies)=>({...scopeBase,dependencies});
  assert.doesNotThrow(()=>validate('scout.verified_contact',{
    kind:'official_publication_route',qualificationRef:qualification,publicationUrl:'https://p.test',
    editorialPurpose:'Submissions',professionalRouteRef:'https://p.test/contact',
    controlEvidence:[evidence],purposeEvidence:[evidence],routeEvidence:[evidence],
    verification:'verified',verifiedAt:period.end,
    investigationCoverage:{status:'complete',reason:'checked',evidenceRefs:[evidence]},limitations:[]
  },scope(qualification)));
  assert.doesNotThrow(()=>validate('paige.editorial_contribution',{
    qualificationRef:qualification,kind:'guest_article',audience:'Readers',readerValue:'Guide',
    fullContentOrResourceRef:'fixture://content',claimEvidenceRefs:[evidence],limitations:[]
  },scope(qualification)));
  assert.doesNotThrow(()=>validate('atlas.organic_page_verification',{
    articleRef:article,publicationClaimRef:claim,requestedUrl:'https://site.test/a',
    headings:[],robots:[],internalLinks:[],accessibility:check,crawlability:check,
    indexability:check,indexing:{...check,verdict:'unknown'},contradictions:[]
  },scope(article,claim)));
  assert.doesNotThrow(()=>validate('atlas.earned_link_verification',{
    qualificationRef:qualification,placementClaimRef:claim,claimedSourceUrl:'https://p.test/a',
    intendedTargetUrl:'https://site.test/a',linkPresence:check,relAttributes:[],redirectChain:[],contradictions:[]
  },scope(qualification,claim)));
  assert.doesNotThrow(()=>validate('atlas.search_visibility_observation',{
    pageRef:article,queryOrCluster:'guide',source:'fixture',period,position:unknown,impressions:unknown,
    clicks:unknown,ctr:unknown,comparabilityKey:'fixture|daily',limitations:[]
  },scope(article)));
  assert.doesNotThrow(()=>validate('rex.outcome_observation',{
    subjectRef:article,kind:'organic',canonicalPageOrTarget:'https://site.test/a',source:'fixture',period,
    sessions:unknown,qualifiedActivity:unknown,conversions:[],commercialOutcomes:[],
    completeness:'unavailable',unknownFields:['sessions'],limitations:[]
  },scope(article)));
  assert.doesNotThrow(()=>validate('atlas.learning_recommendation',{
    objectiveRef:objective,author:'atlas',level:'hypothesis',statement:'Investigate the change',
    supportingRefs:[article],contradictingRefs:[],alternativeExplanations:[],confidence:'low',effect:'advisory_only'
  },scope(objective,article)));
  assert.doesNotThrow(()=>validate('max.mission_audit_event',{
    id:'event-1',...scopeBase,runtimeOwner:'amo',actor:'max',kind:'review',at:period.end,
    relatedRefs:[article],evidenceRefs:[evidence],resultOrDecision:'held',reason:'more evidence required'
  },scope(article)));
  assert.doesNotThrow(()=>validate('max.approval_decision',{
    kind:'publication',packageRef,expectedPackageDigest:packageRef.digest,decision:'declined',approverId:'operator',decidedAt:period.end
  },scope(packageRef)));
  assert.throws(()=>validate('atlas.learning_recommendation',{
    objectiveRef:objective,author:'atlas',level:'hypothesis',statement:'Unsupported',supportingRefs:[],
    contradictingRefs:[],alternativeExplanations:[],confidence:'high',effect:'advisory_only'
  },scope(objective)),/learning_support_missing/);
});
