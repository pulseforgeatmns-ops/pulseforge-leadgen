'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const {ensureOrganicSocialSchema}=require('../packages/capabilities/paigeOrganicSocial/store');
test('organic runtime checks migration-owned schema without issuing DDL',async()=>{
  const rows=Object.entries({
    paige_media_assets:['id','client_id','drive_file_id','visual_hints','metadata'],
    paige_content_backlog:['id','client_id','asset_ids','platform_variants','meta','approval_state'],
    paige_social_platform_history:['client_id','platform','dow','hour_local','sample_count'],
  }).flatMap(([table_name,columns])=>columns.map(column_name=>({table_name,column_name})));
  const calls=[];await ensureOrganicSocialSchema({query:async(sql,args)=>{calls.push([sql,args]);return {rows};}});
  assert.equal(calls.length,1);assert.match(calls[0][0],/^SELECT/);assert.doesNotMatch(calls[0][0],/CREATE|ALTER|DROP/i);
  await assert.rejects(ensureOrganicSocialSchema({query:async()=>({rows:rows.filter(x=>x.column_name!=='platform_variants')})}),/paige_organic_schema_missing:paige_content_backlog.platform_variants/);
});
test('versioned migration owns the fields missing from the old runtime DDL',()=>{
  const sql=fs.readFileSync(path.resolve(__dirname,'../migrations/2026-10-07-paige-anchor-organic-social-002.sql'),'utf8');
  for(const name of ['paige_media_assets','paige_content_backlog','paige_social_platform_history','platform_variants','meta'])assert.match(sql,new RegExp('\\b'+name+'\\b'));
});
