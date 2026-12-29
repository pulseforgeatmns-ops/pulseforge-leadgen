'use strict';
// These assertions exercise an independently authored synthetic sample. The
// trace executes the actual source and queue checks with synthetic transport.
const assert=require('node:assert/strict');
const {execFileSync}=require('node:child_process');
const test=require('node:test');
const path=require('node:path');
const trace=JSON.parse(execFileSync(process.execPath,[
  '--require','./test/helpers/denyExternalProviders.cjs',path.join(__dirname,'helpers','scoutPurchaseTrace.cjs')
],{encoding:'utf8',env:{...process.env,DOTENV_CONFIG_QUIET:'true'}}));
assert.equal(trace.external,0);
assert.equal(trace.observations.length,71);
for(const row of trace.observations) {
  test('026P '+(row.expected?'verify':'hold')+' '+row.line+(row.separate?' [paragraphs]':''),()=>{
    assert.equal(row.scoped.purchaser,row.expected);
    if(!row.expected) {
      assert.equal(row.stop?.stage,'prepare');
      assert.equal(row.reachedPreliminary,undefined);
      return;
    }
    for(const field of ['quotes','packet','notes','normalized']) {
      assert.ok(row[field]?.includes(row.line),'preserve full wording in '+field);
    }
    assert.equal(row.stop,undefined);
    assert.ok(row.withSite && row.reachedPreliminary);
    assert.equal(row.deferred,null);
    assert.equal(row.acceptedUnbound,false);
    if(row.acceptedShortened!==undefined)assert.equal(row.acceptedShortened,false);
    assert.equal(row.decision,'pursue');
    assert.equal(row.rationale,null);
  });
}
