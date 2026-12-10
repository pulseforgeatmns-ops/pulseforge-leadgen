'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const contract=require('../services/paigeSchemaContract');
test('schema contract is derived from the versioned Paige migrations',()=>{
  const c=contract.loadContract();
  for(const table of ['paige_social_content_artifacts','paige_media_assets','paige_content_backlog','paige_social_platform_history'])
    assert.ok(Object.keys(c.tables[table]||{}).length>5,table);
  assert.ok(c.indexes.paige_media_assets_client_discovered_idx);
  assert.ok(c.indexes.paige_social_content_artifacts_tenant_client_idx);
});
test('schema catalog verifier uses SELECT only and reports missing objects',async()=>{
  const calls=[];
  const db={query:async(sql)=>{calls.push(String(sql));return {rows:[]};}};
  const result=await contract.verifyPaigeSchema(db,{tables:['paige_media_assets']});
  assert.equal(result.ok,false);
  assert.ok(result.missing.includes('table paige_media_assets'));
  assert.ok(calls.length>=3&&calls.every(q=>/^\s*SELECT/i.test(q)));
});
