'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const {matches,oldTransfer}=require('../services/anchorParallelResume');
const hash=x=>createHash('sha256').update(JSON.stringify(x)).digest('hex');
const base={transfer:oldTransfer,index:0,domain:'panerabread.com',queueId:'0159698e-a1d3-43a7-b081-3d97b69c64c8'};
const claim=hash([oldTransfer,'benchmark',0]);
const rows=['anchor_search_claim','anchor_search_stop','anchor_search_result'].map((event_type,i)=>({
  event_type,id:i?hash([claim,event_type]):claim,
  payload:{...base,...(i?{provider:'parallel',reason:i===1?'provider_422':'provider_hold'}:{reserved:true})}
}));
test('resume exactly the first interrupted Parallel claim',()=>{
  assert.equal(oldTransfer,hash(['anchor_search_transfer_v2','f6fd36d5104ca1425840dd3e21dc91490de8302d','10']));
  assert.equal(matches(rows,hash),true);
  assert.equal(matches(rows.slice().reverse(),hash),true);
});
test('never replay extra, mismatched, completed or differently blocked work',()=>{
  for(const r of [rows.slice(0,2),rows.concat(rows[0]),[rows[0],rows[1],rows[1]]])assert.equal(matches(r,hash),false);
  for(const [i,field,value] of [[0,'reserved',false],[0,'index',1],[1,'provider','exa'],[1,'reason','provider_402'],
    [1,'transfer','other'],[1,'queueId','other'],[2,'reason','manager_admission_required']]){
    const copy=structuredClone(rows);
    copy[i].payload[field]=value;
    assert.equal(matches(copy,hash),false);
  }
});
