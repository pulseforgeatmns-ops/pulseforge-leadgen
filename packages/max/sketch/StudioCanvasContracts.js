'use strict';

const { sha256 } = require('./ArtifactManifest');
const ID=/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const HASH=/^[a-f0-9]{64}$/;
const PAGE=/^\/(?:[A-Za-z0-9_-]+\/)*[A-Za-z0-9_-]*$/;
const VIEWPORTS=new Set(['desktop','tablet','mobile']);
function bad(field){const error=new Error(`Invalid Sketch Studio contract: ${field}`);error.code='sketch_studio_contract_invalid';throw error;}
function plain(value,keys,field){if(!value||typeof value!=='object'||Array.isArray(value)||![Object.prototype,null].includes(Object.getPrototypeOf(value))||Reflect.ownKeys(value).some(key=>typeof key!=='string'||!keys.includes(key)||!Object.hasOwn(Object.getOwnPropertyDescriptor(value,key),'value')))bad(field);}
function dense(value,max,field){if(!Array.isArray(value)||value.length>max||Reflect.ownKeys(value).length!==value.length+1)bad(field);
  for(let i=0;i<value.length;i++)if(!Object.hasOwn(Object.getOwnPropertyDescriptor(value,String(i))||{},'value'))bad(field);}
function id(value,field){if(typeof value!=='string'||!ID.test(value))bad(field);}
function maybeId(value,field){if(value!==null)id(value,field);}
function hash(value,field){if(typeof value!=='string'||!HASH.test(value))bad(field);}
function canonical(value){if(Array.isArray(value))return `[${value.map(canonical).join(',')}]`;if(value&&typeof value==='object')return `{${Object.keys(value).sort().map(key=>`${JSON.stringify(key)}:${canonical(value[key])}`).join(',')}}`;return JSON.stringify(value);}
function validateCanvasSelectionV1(value){
  plain(value,['schemaVersion','tenantId','objectiveId','siteId','revisionId','comparedRevisionId','viewport','pagePath','scaleMode'],'selection');
  if(value.schemaVersion!=='sketch.canvas.selection.v1')bad('schemaVersion');
  for(const key of ['tenantId','objectiveId','siteId'])id(value[key],key);
  maybeId(value.revisionId,'revisionId');maybeId(value.comparedRevisionId,'comparedRevisionId');
  if(value.comparedRevisionId&&(value.revisionId===null||value.revisionId===value.comparedRevisionId))bad('comparedRevisionId');
  if(!VIEWPORTS.has(value.viewport)||!PAGE.test(value.pagePath)||value.pagePath.includes('//')||!['fit','actual'].includes(value.scaleMode))bad('presentation');
  return Object.freeze({...value});
}
function validateStudioCollaborationTurnV1(value){
  plain(value,['schemaVersion','tenantId','objectiveId','siteId','baseRevisionId','baseManifestHash','conversationSessionId','turnId','idempotencyKey','text','selectedFindingRefs'],'turn');
  if(value.schemaVersion!=='sketch.studio.turn.v1')bad('schemaVersion');
  for(const key of ['tenantId','objectiveId','siteId','turnId','idempotencyKey'])id(value[key],key);
  maybeId(value.baseRevisionId,'baseRevisionId');
  if(value.baseRevisionId===null){if(value.baseManifestHash!==null)bad('baseManifestHash');}else hash(value.baseManifestHash,'baseManifestHash');
  if(value.conversationSessionId!==null)id(value.conversationSessionId,'conversationSessionId');
  if(typeof value.text!=='string'||!value.text.trim()||value.text.length>20000)bad('text');
  dense(value.selectedFindingRefs,20,'selectedFindingRefs');
  if(new Set(value.selectedFindingRefs).size!==value.selectedFindingRefs.length)bad('selectedFindingRefs');
  for(const ref of value.selectedFindingRefs)id(ref,'selectedFindingRefs');
  return Object.freeze({...value,selectedFindingRefs:Object.freeze([...value.selectedFindingRefs])});
}
function fingerprintStudioTurn(value){const turn=validateStudioCollaborationTurnV1(value);return sha256(canonical(turn));}
function validateStudioTurnFeedbackV1(value){
  plain(value,['schemaVersion','turnId','status','conversationSessionId','reply','taskId','revisionId','clarification','uncertainty'],'feedback');
  if(value.schemaVersion!=='sketch.studio.feedback.v1'||!['answered','clarification_required','blocked','running','failed'].includes(value.status))bad('feedback');
  id(value.turnId,'turnId');for(const key of ['conversationSessionId','taskId','revisionId'])maybeId(value[key],key);
  if(typeof value.reply!=='string'||value.reply.length>10000||typeof value.uncertainty!=='string'||value.uncertainty.length>2000||typeof value.clarification!=='string'||value.clarification.length>2000)bad('feedback');
  if(value.status==='clarification_required'&&!value.clarification)bad('clarification');
  return Object.freeze({...value});
}
module.exports={validateCanvasSelectionV1,validateStudioCollaborationTurnV1,validateStudioTurnFeedbackV1,fingerprintStudioTurn};
