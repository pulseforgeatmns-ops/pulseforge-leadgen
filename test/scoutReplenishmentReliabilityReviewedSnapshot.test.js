'use strict';

const {createHash}=require('node:crypto');
const assert=require('node:assert/strict');
const test=require('node:test');
const {reconstruct,restoreReviewedSnapshot}=require('../services/scoutReviewedSnapshot');

test('reconstructs only the reviewed byte ranges and verifies the entire original',()=>{
  const original='<!doctype html>Évidence<script>const nonce="0123456789";</script>';
  const source=Buffer.from(original);
  const profile={
    bytes:source.length,
    snapshotSha256:createHash('sha256').update(source).digest('hex'),
    fields:[{offset:source.indexOf('0123456789'),original:'0123456789'}]
  };
  for(const replacement of ['abcdefabcd','f0e1d2c3b4','5555555555']){
    const live=original.replace('0123456789',replacement);
    assert.equal(reconstruct(live,profile),original);
    assert.equal(reconstruct(live.replace('Évidence','Àvidence'),profile),null);
    assert.equal(reconstruct(live.replace('const','other'),profile),null);
  }
  assert.equal(reconstruct(original.replace('0123456789','x123456789'),profile),null);
  assert.equal(reconstruct(original+' ',profile),null);
});

test('an unmatched source cannot select the production reconstruction',()=>{
  const capture={sourceUrl:'https://example.org/',sourceRecordId:'capture',capturedAt:'2026-12-20T00:00:00Z',
    snapshotSha256:'ef83adf56ace6280b2f6440fdaa7d1917c75a5e674e54a4dff57610a068fb0e0'};
  assert.equal(restoreReviewedSnapshot('body',capture),null);
});
