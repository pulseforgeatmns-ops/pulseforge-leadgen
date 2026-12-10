'use strict';

const { fingerprint } = require('./PublicationContracts');
const STATES=Object.freeze({prepared:'Prepared',awaiting_approval:'Awaiting publication approval',approved:'Approved for exact revision',submitted:'Submitted to destination',claimed:'Claimed; not dispatched',dispatch_attempted:'Dispatch attempted',provider_acknowledged:'Provider acknowledged',live_unverified:'Live, verification incomplete',verified:'Independently verified',failed:'Publication failed',uncertain:'Outcome uncertain; reconciliation required',rollback_under_review:'Rollback under review'});
function publicationReview(record, scope, receiptStatus = undefined) {
  if (!record) return Object.freeze({state:'not_prepared',label:'No publication prepared',verified:false});
  if (record.tenantId!==scope.tenantId||record.objectiveId!==scope.objectiveId||record.siteId!==scope.siteId
      ||record.sourceRevisionId!==scope.revisionId || !Object.hasOwn(STATES,record.state)) throw Error('sketch_publication_review_forbidden');
  const evidence=record.verification;
  const receiptBound=receiptStatus===undefined||(receiptStatus?.verified===true
    && receiptStatus.tenantId===scope.tenantId&&receiptStatus.objectiveId===scope.objectiveId
    && receiptStatus.siteId===scope.siteId&&receiptStatus.sourceRevisionId===scope.revisionId
    && receiptStatus.candidateHash===record.candidateHash);
  const verified=receiptBound&&record.state==='verified' && evidence?.state==='verified'
    && evidence.tenantId===scope.tenantId && evidence.objectiveId===scope.objectiveId && evidence.siteId===scope.siteId
    && evidence.candidateHash===record.candidateHash && evidence.deploymentId===record.deploymentId
    && evidence.evidenceHash===fingerprint(Object.fromEntries(Object.entries(evidence).filter(([key])=>key!=='evidenceHash')))
    && Object.values(evidence.checks||{}).every(value=>value===true) && Object.keys(evidence.checks||{}).length>=8
    && record.receiptHash===fingerprint({candidateHash:record.candidateHash,approvalHash:record.approvalHash,
      deploymentId:record.deploymentId,verificationHash:evidence.evidenceHash,state:'verified'});
  const state=receiptStatus?.state&&Object.hasOwn(STATES,receiptStatus.state)
    ?receiptStatus.state==='verified'&&!verified?'live_unverified':receiptStatus.state
    :verified?'verified':record.state==='verified'?'live_unverified':record.state;
  return Object.freeze({state,
    label:STATES[state],
    verified:state==='verified',operation:record.operation||null,deploymentId:record.deploymentId||null,
    evidenceHash:evidence?.evidenceHash||null});
}
module.exports={publicationReview,STATES};
