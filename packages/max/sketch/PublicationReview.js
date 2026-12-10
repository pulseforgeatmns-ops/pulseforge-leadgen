'use strict';

const { fingerprint } = require('./PublicationContracts');
const STATES=Object.freeze({prepared:'Prepared',awaiting_approval:'Awaiting publication approval',approved:'Approved for exact revision',submitted:'Submitted to destination',provider_acknowledged:'Provider acknowledged',live_unverified:'Live, verification incomplete',verified:'Independently verified',failed:'Publication failed',uncertain:'Outcome uncertain; reconciliation required',rollback_under_review:'Rollback under review'});
function publicationReview(record, scope) {
  if (!record) return Object.freeze({state:'not_prepared',label:'No publication prepared',verified:false});
  if (record.tenantId!==scope.tenantId||record.objectiveId!==scope.objectiveId||record.siteId!==scope.siteId
      ||record.sourceRevisionId!==scope.revisionId || !Object.hasOwn(STATES,record.state)) throw Error('sketch_publication_review_forbidden');
  const evidence=record.verification;
  const verified=record.state==='verified' && evidence?.state==='verified'
    && evidence.tenantId===scope.tenantId && evidence.objectiveId===scope.objectiveId && evidence.siteId===scope.siteId
    && evidence.candidateHash===record.candidateHash && evidence.deploymentId===record.deploymentId
    && evidence.evidenceHash===fingerprint(Object.fromEntries(Object.entries(evidence).filter(([key])=>key!=='evidenceHash')))
    && Object.values(evidence.checks||{}).every(value=>value===true) && Object.keys(evidence.checks||{}).length>=8
    && record.receiptHash===fingerprint({candidateHash:record.candidateHash,approvalHash:record.approvalHash,
      deploymentId:record.deploymentId,verificationHash:evidence.evidenceHash,state:'verified'});
  return Object.freeze({state:verified?'verified':record.state==='verified'?'live_unverified':record.state,
    label:verified?STATES.verified:record.state==='verified'?STATES.live_unverified:STATES[record.state],
    verified,operation:record.operation||null,deploymentId:record.deploymentId||null,
    evidenceHash:evidence?.evidenceHash||null});
}
module.exports={publicationReview,STATES};
