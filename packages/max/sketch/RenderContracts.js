'use strict';

const { sha256 } = require('./ArtifactManifest');
const HEX = /^[0-9a-f]{64}$/;
const VIEWPORTS = Object.freeze({ desktop:{width:1440,height:900}, tablet:{width:768,height:1024}, mobile:{width:390,height:844} });
const VERDICTS = new Set(['pass','fail','indeterminate']);
function bad(field) { const e = new Error(`Invalid Sketch render contract: ${field}`); e.code = 'sketch_render_invalid'; e.field = field; throw e; }
function plain(v, keys, field) {
  if (!v || typeof v !== 'object' || Array.isArray(v) || ![Object.prototype,null].includes(Object.getPrototypeOf(v))
    || Reflect.ownKeys(v).some(k => typeof k !== 'string' || !keys.includes(k) || !Object.hasOwn(Object.getOwnPropertyDescriptor(v,k),'value'))) bad(field);
}
function id(v, field) { if (typeof v !== 'string' || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(v)) bad(field); }
function hash(v, field) { if (typeof v !== 'string' || !HEX.test(v)) bad(field); }
function integer(v, field, min, max) { if (!Number.isSafeInteger(v) || v<min || v>max) bad(field); }
function denseArray(v, field, max) {
  if (!Array.isArray(v) || v.length>max || Reflect.ownKeys(v).length!==v.length+1) bad(field);
  for(let i=0;i<v.length;i++) if(!Object.hasOwn(Object.getOwnPropertyDescriptor(v,String(i))||{},'value')) bad(field);
}
function canonical(v) {
  if (Array.isArray(v)) return `[${v.map(canonical).join(',')}]`;
  if (v && typeof v === 'object') return `{${Object.keys(v).sort().map(k=>`${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
  return JSON.stringify(v);
}
function fingerprintRenderJob(job) { const {fingerprint:ignored,...body}=job; return sha256(canonical(body)); }
function validateRenderProfileV1(p) {
  plain(p,['schemaVersion','profileId','allowedViewports','navigationTimeoutMs','jobTimeoutMs','maxSourceBytes','maxPages','maxScreenshotBytes','fixtureOnly'],'profile');
  if (p.schemaVersion!=='sketch.render.profile.v1') bad('profile.schemaVersion'); id(p.profileId,'profile.profileId');
  denseArray(p.allowedViewports,'profile.allowedViewports',3);
  if (p.allowedViewports.length!==3
    || p.allowedViewports.join(',')!=='desktop,tablet,mobile') bad('profile.allowedViewports');
  integer(p.navigationTimeoutMs,'profile.navigationTimeoutMs',1000,15000);
  integer(p.jobTimeoutMs,'profile.jobTimeoutMs',3000,60000);
  if (p.jobTimeoutMs < p.navigationTimeoutMs) bad('profile.jobTimeoutMs');
  integer(p.maxSourceBytes,'profile.maxSourceBytes',1,2_000_000);
  integer(p.maxPages,'profile.maxPages',1,20);
  integer(p.maxScreenshotBytes,'profile.maxScreenshotBytes',1,10_000_000);
  if (p.fixtureOnly!==true) bad('profile.fixtureOnly'); // No production profile is approved.
  return Object.freeze({...p,allowedViewports:Object.freeze([...p.allowedViewports])});
}
function validateRenderJobV1(j) {
  plain(j,['schemaVersion','jobId','tenantId','objectiveId','taskId','delegationId','siteId','sourceRevisionId',
    'sourceArtifactId','sourceManifestHash','sourceContentHash','profileId','fenceEpoch','logicalKey','createdAt','deadlineAt','fingerprint'],'job');
  if (j.schemaVersion!=='sketch.render.job.v1') bad('job.schemaVersion');
  for(const k of ['jobId','tenantId','objectiveId','taskId','delegationId','siteId','sourceRevisionId','sourceArtifactId','profileId','logicalKey']) id(j[k],`job.${k}`);
  hash(j.sourceManifestHash,'job.sourceManifestHash'); hash(j.sourceContentHash,'job.sourceContentHash'); hash(j.fingerprint,'job.fingerprint');
  integer(j.fenceEpoch,'job.fenceEpoch',0,Number.MAX_SAFE_INTEGER);
  for(const k of ['createdAt','deadlineAt']) if (typeof j[k]!=='string' || !/^\d{4}-\d\d-\d\dT/.test(j[k]) || Number.isNaN(Date.parse(j[k]))) bad(`job.${k}`);
  if(Date.parse(j.deadlineAt)<=Date.parse(j.createdAt)) bad('job.deadlineAt');
  if (fingerprintRenderJob(j)!==j.fingerprint) bad('job.fingerprint');
  return Object.freeze({...j});
}
function createRenderJobV1(fields) { const body={schemaVersion:'sketch.render.job.v1',...fields}; return validateRenderJobV1({...body,fingerprint:fingerprintRenderJob(body)}); }
function validateRenderEvidencePayloadV1(e) {
  plain(e,['schemaVersion','jobId','jobFingerprint','tenantId','objectiveId','taskId','delegationId','siteId','sourceRevisionId',
    'sourceArtifactId','sourceManifestHash','sourceContentHash','profileId','rendererVersion','browserVersion',
    'status','screenshots','findings','networkBlockedCount','formsSimulated','startedAt','completedAt'],'evidence');
  if (e.schemaVersion!=='sketch.render.evidence.v1') bad('evidence.schemaVersion');
  for(const k of ['jobId','tenantId','objectiveId','taskId','delegationId','siteId','sourceRevisionId','sourceArtifactId','profileId','rendererVersion','browserVersion']) id(e[k],`evidence.${k}`);
  hash(e.jobFingerprint,'evidence.jobFingerprint'); hash(e.sourceManifestHash,'evidence.sourceManifestHash'); hash(e.sourceContentHash,'evidence.sourceContentHash');
  if (!['completed','partial','blocked','failed'].includes(e.status)) bad('evidence.status');
  denseArray(e.screenshots,'evidence.screenshots',3);
  for(const shot of e.screenshots) {
    plain(shot,['viewport','artifactId','sha256','width','height'],'screenshot');
    if (!VIEWPORTS[shot.viewport]) bad('screenshot.viewport'); id(shot.artifactId,'screenshot.artifactId'); hash(shot.sha256,'screenshot.sha256');
    integer(shot.width,'screenshot.width',1,20000); integer(shot.height,'screenshot.height',1,50000);
  }
  if(new Set(e.screenshots.map(x=>x.viewport)).size!==e.screenshots.length) bad('evidence.screenshots');
  denseArray(e.findings,'evidence.findings',2000);
  for(const f of e.findings) {
    plain(f,['viewport','route','criterion','verdict','detail','simulated'],'finding');
    if (!VIEWPORTS[f.viewport] || typeof f.route!=='string' || !f.route.startsWith('/') || f.route.length>256
      || typeof f.criterion!=='string' || !/^[a-z_]{3,64}$/.test(f.criterion)
      || !VERDICTS.has(f.verdict) || typeof f.detail!=='string' || f.detail.length>1000
      || typeof f.simulated!=='boolean') bad('finding');
  }
  integer(e.networkBlockedCount,'evidence.networkBlockedCount',0,100000);
  integer(e.formsSimulated,'evidence.formsSimulated',0,100000);
  for(const k of ['startedAt','completedAt']) if(typeof e[k]!=='string' || Number.isNaN(Date.parse(e[k]))) bad(`evidence.${k}`);
  if(Date.parse(e.completedAt)<Date.parse(e.startedAt)) bad('evidence.completedAt');
  if(e.status==='completed' && e.screenshots.map(x=>x.viewport).join(',')!=='desktop,tablet,mobile') bad('evidence.screenshots');
  return Object.freeze({...e,screenshots:Object.freeze(e.screenshots.map(x=>Object.freeze({...x}))),
    findings:Object.freeze(e.findings.map(x=>Object.freeze({...x})))});
}
module.exports={VIEWPORTS,validateRenderProfileV1,validateRenderJobV1,createRenderJobV1,fingerprintRenderJob,validateRenderEvidencePayloadV1};
