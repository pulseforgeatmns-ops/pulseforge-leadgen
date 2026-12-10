'use strict';

const { sha256 } = require('./ArtifactManifest');
const HEX=/^[0-9a-f]{64}$/;
const ID=/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const VERSIONS=Object.freeze({
  CreativeBriefV1:'sketch.creative.brief.v1', DesignSystemV1:'sketch.design.system.v1',
  DesignConceptV1:'sketch.design.concept.v1', CreativeImplementationV1:'sketch.creative.implementation.v1',
  CreativeCritiqueV1:'sketch.creative.critique.v1',
});
function bad(field) { const e=new Error(`Invalid Sketch creative contract: ${field}`);e.code='sketch_creative_invalid';e.field=field;throw e; }
function obj(v,keys,f) {if(!v||typeof v!=='object'||Array.isArray(v)||![Object.prototype,null].includes(Object.getPrototypeOf(v))
  ||Reflect.ownKeys(v).some(k=>typeof k!=='string'||!keys.includes(k)||!Object.hasOwn(Object.getOwnPropertyDescriptor(v,k),'value')))bad(f);}
function arr(v,f,max=100) {if(!Array.isArray(v)||v.length>max||Reflect.ownKeys(v).length!==v.length+1)bad(f);
  for(let i=0;i<v.length;i++)if(!Object.hasOwn(Object.getOwnPropertyDescriptor(v,String(i))||{},'value'))bad(f);}
function id(v,f) {if(typeof v!=='string'||!ID.test(v))bad(f);}
function hash(v,f) {if(typeof v!=='string'||!HEX.test(v))bad(f);}
function str(v,f,max=1000) {if(typeof v!=='string'||!v.trim()||v!==v.trim()||v.length>max)bad(f);}
function nullable(v,f) {if(v!==null)id(v,f);}
function canonical(v) {if(Array.isArray(v))return `[${v.map(canonical).join(',')}]`;
  if(v&&typeof v==='object')return `{${Object.keys(v).sort().map(k=>`${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
  return JSON.stringify(v);}
function fingerprint(v) {const {fingerprint:ignored,...body}=v;return sha256(canonical(body));}
function freeze(v) {if(v&&typeof v==='object'){Object.values(v).forEach(freeze);Object.freeze(v);}return v;}
function copy(v,f='root',seen=new Set()) {
  if(v===null||typeof v==='string'||typeof v==='boolean'||typeof v==='number'&&Number.isFinite(v))return v;
  if(seen.has(v))bad(f);seen.add(v);
  let out;
  if(Array.isArray(v)){arr(v,f,1000);out=v.map((x,i)=>copy(x,`${f}[${i}]`,seen));}
  else {if(!v||typeof v!=='object'||![Object.prototype,null].includes(Object.getPrototypeOf(v)))bad(f);
    out={};for(const k of Reflect.ownKeys(v)){if(typeof k!=='string'||['__proto__','constructor','prototype'].includes(k))bad(f);
      const d=Object.getOwnPropertyDescriptor(v,k);if(!d||!Object.hasOwn(d,'value'))bad(`${f}.${k}`);out[k]=copy(d.value,`${f}.${k}`,seen);}}
  seen.delete(v);return out;
}
function common(c) {
  obj(c.identity,['tenantId','objectiveId','taskId','delegationId','siteId','revisionId','parentRevisionId'],'identity');
  for(const k of ['tenantId','objectiveId','taskId','delegationId','siteId','revisionId'])id(c.identity[k],`identity.${k}`);
  nullable(c.identity.parentRevisionId,'identity.parentRevisionId');
  obj(c.authority,['brandRef','brandHash','brandConstraints','paigeMessages'],'authority');
  id(c.authority.brandRef,'authority.brandRef');hash(c.authority.brandHash,'authority.brandHash');
  arr(c.authority.brandConstraints,'authority.brandConstraints');
  for(const x of c.authority.brandConstraints)str(x,'authority.brandConstraint',300);
  arr(c.authority.paigeMessages,'authority.paigeMessages');
  if(!c.authority.paigeMessages.length)bad('authority.paigeMessages');
  for(const p of c.authority.paigeMessages){obj(p,['ref','hash'],'authority.paigeMessage');id(p.ref,'authority.paigeMessage.ref');hash(p.hash,'authority.paigeMessage.hash');}
  obj(c.provenance,['evidenceRefs','operatorDirectionRef'],'provenance');
  arr(c.provenance.evidenceRefs,'provenance.evidenceRefs');
  for(const e of c.provenance.evidenceRefs){obj(e,['ref','tenantId','hash','kind'],'provenance.evidenceRef');
    id(e.ref,'provenance.evidenceRef.ref');id(e.tenantId,'provenance.evidenceRef.tenantId');
    if(e.tenantId!==c.identity.tenantId)bad('provenance.evidenceRef.tenantId');hash(e.hash,'provenance.evidenceRef.hash');
    if(!['operator','observed','paige','brand','render'].includes(e.kind))bad('provenance.evidenceRef.kind');}
  nullable(c.provenance.operatorDirectionRef,'provenance.operatorDirectionRef');
}
function refSet(c) {return new Set(c.provenance.evidenceRefs.map(x=>x.ref));}
function checkBrief(c) {
  obj(c.content,['audience','goals','visualDirection','claims','messageRefs','unresolved'],'content');
  str(c.content.audience,'content.audience');arr(c.content.goals,'content.goals');for(const x of c.content.goals)str(x,'content.goal');
  str(c.content.visualDirection,'content.visualDirection');arr(c.content.messageRefs,'content.messageRefs');
  const paige=new Set(c.authority.paigeMessages.map(x=>x.ref));
  for(const x of c.content.messageRefs){id(x,'content.messageRef');if(!paige.has(x))bad('content.messageRefs');}
  arr(c.content.claims,'content.claims');const refs=refSet(c);
  for(const x of c.content.claims){obj(x,['text','evidenceRef','paigeMessageRef'],'content.claim');str(x.text,'content.claim.text');
    id(x.evidenceRef,'content.claim.evidenceRef');id(x.paigeMessageRef,'content.claim.paigeMessageRef');
    if(!refs.has(x.evidenceRef)||!paige.has(x.paigeMessageRef))bad('content.claim.authority');}
  arr(c.content.unresolved,'content.unresolved');for(const x of c.content.unresolved)str(x,'content.unresolved');
}
function checkSystem(c) {
  obj(c.content,['tokens','componentRules','brandConstraintRefs'],'content');arr(c.content.tokens,'content.tokens');
  for(const x of c.content.tokens){obj(x,['name','value','purpose'],'content.token');id(x.name,'content.token.name');str(x.value,'content.token.value');str(x.purpose,'content.token.purpose');}
  arr(c.content.componentRules,'content.componentRules');for(const x of c.content.componentRules)str(x,'content.componentRule');
  arr(c.content.brandConstraintRefs,'content.brandConstraintRefs');
  for(const x of c.content.brandConstraintRefs){str(x,'content.brandConstraintRef',300);if(!c.authority.brandConstraints.includes(x))bad('content.brandConstraintRefs');}
}
const GENERIC=new Set(['modern clean professional','clean modern design','sleek professional website','beautiful user friendly design']);
function checkConcept(c) {
  obj(c.content,['visualThesis','distinctiveDecisions','preservedConstraintRefs','messageRefs','claimRefs',
    'conceptArtifactRef','designSystemArtifactId','designSystemManifestHash'],'content');
  str(c.content.visualThesis,'content.visualThesis');
  if(GENERIC.has(c.content.visualThesis.toLowerCase().replace(/[.!]$/,'')))bad('content.genericConcept');
  arr(c.content.distinctiveDecisions,'content.distinctiveDecisions');
  if(!c.content.distinctiveDecisions.length)bad('content.genericConcept');
  const refs=refSet(c),paige=new Set(c.authority.paigeMessages.map(x=>x.ref));
  for(const x of c.content.distinctiveDecisions){obj(x,['id','decision','why','evidenceRef'],'content.decision');
    id(x.id,'content.decision.id');str(x.decision,'content.decision.decision');str(x.why,'content.decision.why');
    id(x.evidenceRef,'content.decision.evidenceRef');if(!refs.has(x.evidenceRef))bad('content.decision.evidenceRef');}
  arr(c.content.preservedConstraintRefs,'content.preservedConstraintRefs');
  for(const x of c.content.preservedConstraintRefs){str(x,'content.preservedConstraintRef',300);if(!c.authority.brandConstraints.includes(x))bad('content.preservedConstraintRefs');}
  arr(c.content.messageRefs,'content.messageRefs');for(const x of c.content.messageRefs){id(x,'content.messageRef');if(!paige.has(x))bad('content.messageRefs');}
  arr(c.content.claimRefs,'content.claimRefs');for(const x of c.content.claimRefs){id(x,'content.claimRef');if(!refs.has(x))bad('content.claimRefs');}
  id(c.content.conceptArtifactRef,'content.conceptArtifactRef');
  id(c.content.designSystemArtifactId,'content.designSystemArtifactId');hash(c.content.designSystemManifestHash,'content.designSystemManifestHash');
}
function checkImplementation(c) {
  obj(c.content,['conceptArtifactId','conceptManifestHash','sourceBundleArtifactId','sourceBundleHash','preservedDecisionIds','changedDecisionIds'],'content');
  for(const k of ['conceptArtifactId','sourceBundleArtifactId'])id(c.content[k],`content.${k}`);
  for(const k of ['conceptManifestHash','sourceBundleHash'])hash(c.content[k],`content.${k}`);
  for(const k of ['preservedDecisionIds','changedDecisionIds']){arr(c.content[k],`content.${k}`);for(const x of c.content[k])id(x,`content.${k}`);}
  if(new Set([...c.content.preservedDecisionIds,...c.content.changedDecisionIds]).size!==c.content.preservedDecisionIds.length+c.content.changedDecisionIds.length)bad('content.decisions');
}
function checkCritique(c) {
  obj(c.content,['renderEvidenceArtifactId','renderEvidenceHash','screenshotRefs','findings','overallState'],'content');
  id(c.content.renderEvidenceArtifactId,'content.renderEvidenceArtifactId');hash(c.content.renderEvidenceHash,'content.renderEvidenceHash');
  arr(c.content.screenshotRefs,'content.screenshotRefs');for(const x of c.content.screenshotRefs)id(x,'content.screenshotRef');
  arr(c.content.findings,'content.findings',500);
  for(const x of c.content.findings){obj(x,['id','classification','criterion','verdict','evidenceRef','decisionId','explanation'],'content.finding');
    id(x.id,'content.finding.id');id(x.criterion,'content.finding.criterion');id(x.evidenceRef,'content.finding.evidenceRef');
    nullable(x.decisionId,'content.finding.decisionId');
    str(x.explanation,'content.finding.explanation');
    if(!['objective_check','objective_defect','subjective_judgment','unverified'].includes(x.classification)
      ||!['pass','fail','indeterminate'].includes(x.verdict))bad('content.finding');
    if(x.classification==='unverified'&&x.verdict!=='indeterminate')bad('content.finding.verdict');
    if(x.classification==='objective_defect'&&x.verdict!=='fail')bad('content.finding.verdict');
    if(x.classification==='objective_check'&&x.verdict!=='pass')bad('content.finding.verdict');
    if(x.classification==='subjective_judgment'?!c.content.screenshotRefs.includes(x.evidenceRef)
      :x.evidenceRef!==c.content.renderEvidenceArtifactId)bad('content.finding.evidenceRef');
  }
  if(!['review_required','blocked','incomplete'].includes(c.content.overallState))bad('content.overallState');
  if(!c.content.screenshotRefs.length && c.content.overallState==='review_required')bad('content.screenshotRefs');
}
const CHECKS={CreativeBriefV1:checkBrief,DesignSystemV1:checkSystem,DesignConceptV1:checkConcept,
  CreativeImplementationV1:checkImplementation,CreativeCritiqueV1:checkCritique};
function validateCreativeContractV1(kind,input) {
  if(!Object.hasOwn(VERSIONS,kind))bad('kind');
  const c=copy(input);
  obj(c,['schemaVersion','identity','authority','provenance','content','fingerprint'],'root');
  if(c.schemaVersion!==VERSIONS[kind])bad('schemaVersion');common(c);CHECKS[kind](c);
  hash(c.fingerprint,'fingerprint');if(c.fingerprint!==fingerprint(c))bad('fingerprint');
  return freeze(c);
}
function createCreativeContractV1(kind,fields) {const body={schemaVersion:VERSIONS[kind],...fields};return validateCreativeContractV1(kind,{...body,fingerprint:fingerprint(body)});}
const validateCreativeBriefV1=input=>validateCreativeContractV1('CreativeBriefV1',input);
const validateDesignSystemV1=input=>validateCreativeContractV1('DesignSystemV1',input);
const validateDesignConceptV1=input=>validateCreativeContractV1('DesignConceptV1',input);
const validateCreativeImplementationV1=input=>validateCreativeContractV1('CreativeImplementationV1',input);
const validateCreativeCritiqueV1=input=>validateCreativeContractV1('CreativeCritiqueV1',input);
module.exports={VERSIONS,createCreativeContractV1,validateCreativeContractV1,validateCreativeBriefV1,
  validateDesignSystemV1,validateDesignConceptV1,validateCreativeImplementationV1,validateCreativeCritiqueV1};
