'use strict';

const {createHash}=require('node:crypto');

const digest=bytes=>createHash('sha256').update(bytes).digest('hex');

// These offsets are from one operator-reviewed first-party capture. Only
// the three public, expiring Elementor script values can be reconstructed.
// A new source, capture, or change anywhere else still needs a new review.
const reviewed = {
  sourceUrl:'https://feltoninc.com/capabilities/manufacturing-services/',
  sourceRecordId:'capture_d3520bf8-de30-4d6f-9fc5-b35f34fb8ff1',
  capturedAt:'2026-12-19T16:39:17.896Z',
  snapshotSha256:'ef83adf56ace6280b2f6440fdaa7d1917c75a5e674e54a4dff57610a068fb0e0',
  bytes:124432,
  fields:[
    {offset:116724,original:'0e49f37939'}, // floatingButtonsClickTracking
    {offset:116759,original:'dbb61a9a90'}, // atomicFormsSendForm
    {offset:119359,original:'9ec6ac2331'}, // nonce
  ]
};

function reconstruct(body, capture) {
  const bytes=Buffer.from(body,'utf8');
  if(bytes.length!==capture.bytes)return null;
  for(const {offset,original} of capture.fields){
    const live=bytes.subarray(offset,offset+original.length);
    if(!/^[a-f0-9]{10}$/.test(live.toString('latin1')))return null;
    bytes.write(original,offset,original.length,'ascii');
  }
  return digest(bytes)===capture.snapshotSha256 ? bytes.toString('utf8') : null;
}

function restoreReviewedSnapshot(body,page) {
  if(page.sourceUrl!==reviewed.sourceUrl||page.snapshotSha256!==reviewed.snapshotSha256||
     page.sourceRecordId!==reviewed.sourceRecordId||page.capturedAt!==reviewed.capturedAt)return null;
  return reconstruct(body,reviewed);
}

module.exports={restoreReviewedSnapshot,reconstruct};
