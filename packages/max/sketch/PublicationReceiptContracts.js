'use strict';

const {fingerprint}=require('./PublicationContracts');
const ID=/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const HASH=/^[a-f0-9]{64}$/;
function fail(field){const e=new Error(`Invalid Sketch publication receipt: ${field}`);e.code='sketch_receipt_invalid';throw e;}
function plain(value){
  if(!value||typeof value!=='object'||Array.isArray(value)||![Object.prototype,null].includes(Object.getPrototypeOf(value)))fail('object');
  const out={};for(const key of Reflect.ownKeys(value)){
    const d=Object.getOwnPropertyDescriptor(value,key);
    if(typeof key!=='string'||!d||!Object.hasOwn(d,'value')||['__proto__','constructor','prototype'].includes(key))fail('object');
    out[key]=d.value;
  }return out;
}
function shape(value,fields){const v=plain(value);if(Object.keys(v).length!==fields.length||fields.some(k=>!Object.hasOwn(v,k)))fail('shape');return v;}
function id(v,k){if(typeof v!=='string'||!ID.test(v))fail(k);}
function hash(v,k){if(typeof v!=='string'||!HASH.test(v))fail(k);}
function date(v,k){if(typeof v!=='string'||!/^\d{4}-\d\d-\d\dT/.test(v)||!Number.isFinite(Date.parse(v)))fail(k);}
function payload(v){const p=shape(v,['blobId','storageRef','sha256','byteLength','mimeType']);
  id(p.blobId,'payload.blobId');id(p.storageRef,'payload.storageRef');hash(p.sha256,'payload.sha256');
  if(!Number.isSafeInteger(p.byteLength)||p.byteLength<1||p.byteLength>50_000_000)fail('payload.byteLength');
  if(p.mimeType!=='application/json')fail('payload.mimeType');return Object.freeze(p);
}
const RECEIPT_FIELDS=['schemaVersion','receiptId','tenantId','objectiveId','siteId','publicationTaskId',
  'publicationDelegationId','sourceRevisionId','sourceArtifactId','sourceCreatorTaskId','sourceCreatorDelegationId',
  'sourceManifestHash','sourceContentHash','candidateHash','candidateEnvelopeHash','operation','destinationId',
  'environmentId','logicalEffectKey','effectFingerprint','claimKey','claimFingerprint','providerCorrelationId',
  'payload','createdAt','receiptHash'];
function validateSketchPublicationReceiptV1(value){const v=shape(value,RECEIPT_FIELDS);
  if(v.schemaVersion!=='sketch.publication.receipt.v1')fail('schemaVersion');
  for(const k of ['receiptId','tenantId','objectiveId','siteId','publicationTaskId','publicationDelegationId',
    'sourceRevisionId','sourceArtifactId','sourceCreatorTaskId','sourceCreatorDelegationId','destinationId',
    'environmentId','logicalEffectKey','claimKey'])id(v[k],k);
  if(v.sourceCreatorTaskId===v.publicationTaskId||v.sourceCreatorDelegationId===v.publicationDelegationId)fail('task_separation');
  for(const k of ['sourceManifestHash','sourceContentHash','candidateHash','candidateEnvelopeHash','effectFingerprint','claimFingerprint','receiptHash'])hash(v[k],k);
  if(!['publish','rollback'].includes(v.operation))fail('operation');
  if(v.providerCorrelationId!==null)id(v.providerCorrelationId,'providerCorrelationId');
  v.payload=payload(v.payload);date(v.createdAt,'createdAt');
  const {receiptHash,...body}=v;if(receiptHash!==fingerprint(body))fail('receiptHash');return Object.freeze(v);
}
function createSketchPublicationReceiptV1(fields){const body={schemaVersion:'sketch.publication.receipt.v1',...fields};
  return validateSketchPublicationReceiptV1({...body,receiptHash:fingerprint(body)});
}
const EVENT_FIELDS=['schemaVersion','eventId','receiptId','tenantId','siteId','publicationTaskId',
  'verificationTaskId','verificationDelegationId','verifierId','logicalVerificationKey','verdict',
  'evidence','observedAt','eventHash'];
function validateSketchPublicationVerificationEventV1(value){const v=shape(value,EVENT_FIELDS);
  if(v.schemaVersion!=='sketch.publication.verification-event.v1')fail('schemaVersion');
  for(const k of ['eventId','receiptId','tenantId','siteId','publicationTaskId','verificationTaskId',
    'verificationDelegationId','verifierId','logicalVerificationKey'])id(v[k],k);
  if(v.verificationTaskId===v.publicationTaskId)fail('independent_task');
  if(!['verified','contradicted','unverifiable'].includes(v.verdict))fail('verdict');
  v.evidence=payload(v.evidence);date(v.observedAt,'observedAt');hash(v.eventHash,'eventHash');
  const {eventHash,...body}=v;if(v.eventHash!==fingerprint(body))fail('eventHash');return Object.freeze(v);
}
function createSketchPublicationVerificationEventV1(fields){const body={schemaVersion:'sketch.publication.verification-event.v1',...fields};
  return validateSketchPublicationVerificationEventV1({...body,eventHash:fingerprint(body)});
}
module.exports={validateSketchPublicationReceiptV1,createSketchPublicationReceiptV1,
  validateSketchPublicationVerificationEventV1,createSketchPublicationVerificationEventV1};
