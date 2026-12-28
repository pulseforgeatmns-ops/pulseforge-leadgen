'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const {reconstruct,restoreReviewedSnapshot}=require('../services/scoutReviewedSnapshot');
const sha=b=>createHash('sha256').update(b).digest('hex');

const fields=[116724,116759,119359].map((offset,i)=>({offset,original:String(i+1).repeat(10)}));
const profile={bytes:124432,fields,snapshotSha256:'f63e5a1a67e8c70e85a89e029f2759cc7ff0441edd2bd560e0b83c03ac71097c'};
const fixture=Buffer.alloc(profile.bytes,32);
fixture.write('<p>Équipement — synthetic facility evidence</p>');
for(const {offset,original} of fields)fixture.write(original,offset);
const original=fixture.toString();
const rotated=value=>{
  const copy=Buffer.from(fixture);
  for(const {offset} of fields)copy.write(value,offset);
  return copy;
};

test('006U restores three byte ranges only under the full synthetic capture digest',()=>{
  assert.equal(sha(fixture),profile.snapshotSha256);
  assert.ok(original.length<profile.bytes);
  for(const value of ['0000000000','abc0123def','ffffffffff']){
    const live=rotated(value);
    const restored=reconstruct(live.toString(),profile);
    assert.ok(restored===original);
    assert.equal(sha(restored),profile.snapshotSha256);
    for(const {offset} of fields){
      for(const [delta,byte] of [[-1,'x'],[10,'x'],[0,'G'],[9,'F'],[4,' '],[2,'é']]){
        const changed=Buffer.from(live);
        changed.write(byte,offset+delta);
        assert.equal(reconstruct(changed.toString(),profile),null);
      }
    }
    for(const text of [live.toString().replace('facility','building'),live.toString()+' ',live.toString().slice(1)])
      assert.equal(reconstruct(text,profile),null);
  }
});

test('006U verifies every capture identity field before decoding the body',()=>{
  const identity={sourceUrl:'https://feltoninc.com/capabilities/manufacturing-services/',
    sourceRecordId:'capture_d3520bf8-de30-4d6f-9fc5-b35f34fb8ff1',
    capturedAt:'2026-12-19T16:39:17.896Z',
    snapshotSha256:'ef83adf56ace6280b2f6440fdaa7d1917c75a5e674e54a4dff57610a068fb0e0'};
  let reads=0;
  const probe={valueOf(){reads++;return original}};
  for(const key of Object.keys(identity))
    assert.equal(restoreReviewedSnapshot(probe,{...identity,[key]:'other'}),null);
  assert.equal(reads,0);
  assert.equal(restoreReviewedSnapshot(probe,identity),null);
  assert.equal(reads,1);
});

test('006U ordinary offline review requires exact bytes even at the three offsets',async t=>{
  const web=require('../services/scoutCommercialEvidenceCollection');
  const {replayPage}=require('../services/scoutQueueReview');
  const page={sourceUrl:'https://factory.example.org/',snapshotSha256:profile.snapshotSha256};
  let body=original;
  t.mock.method(web,'resolvePublicHost',async()=>({address:'192.0.2.1'}));
  t.mock.method(web,'httpsTransport',async()=>({status:200,body}));
  const read=()=>replayPage(page,'factory.example.org');
  assert.ok(await read()===original);
  for(body of [rotated('0123456789').toString(),original.replace('facility','building')])
    await assert.rejects(read(),{code:'scout_queue_source_changed'});
});
