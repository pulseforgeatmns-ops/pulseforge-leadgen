'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const hash=x=>createHash('sha256').update(JSON.stringify(x)).digest('hex');
function loadPair(){
  const src=require('node:fs').readFileSync(require.resolve('../services/anchorReadyPair'),'utf8');
  const m={};
  const deps={
    '../packages/acquisition-mission/DailyOutboundPolicy':{hash},
    './anchorV3':{need:(ok,code)=>{if(!ok)throw Error(code);}},
    './scoutBoundedAcquisitionBudget':{transaction:async(db,fn)=>fn(db)},
    './scoutQueueAdmission':{operator:async()=>{}},
    './anchorRampGrant':{},'./governedOutboundStore':{},'./anchorScopedResume':{},'./acquisitionCandidateDecision':{}
  };
  new Function('module','require',src)(m,n=>{assert.ok(deps[n],n);return deps[n];});
  return m.exports;
}
const pair=loadPair();
const site={domain:'example.org',name:'Example Person',role:'Facilities Manager',mail:'example.org'};
const p={domain:site.domain,person:site.name,role:site.role,email:'person@example.org',source:'a',status:'admitted'};
test('only unique, admitted identities with the original employer and title are selectable',()=>{
  assert.equal(pair.select([p],site),p);
  for(const rows of [[],[p,p],...[{person:'Other Person'},{email:'person@other.org'},{status:'pending_admission'},{role:'Teacher'},{source:null}].map(x=>[{...p,...x}])])
    assert.throws(()=>pair.select(rows,site),/pair_admission_changed/);
});
test('require both original Bouncer checkpoints and the successful outcome',()=>{
  const r={...p,status:'verified_pending_admission',provider:'bouncer',approval:'grant'};
  const proofs=['bouncer','bouncer_request'].map(step=>({id:hash(['anchor_contact_v6','10',r.domain,step]),
    event_type:'anchor_contact_'+step,payload:{recipient:hash(r.email),source:r.source,domain:r.domain,approval:r.approval}}));
  assert.ok(pair.verifiedProof(r,proofs));
  assert.ok(!pair.verifiedProof(r,proofs.slice(1)));
  assert.ok(!pair.verifiedProof(r,[proofs[0],proofs[0]]));
  for(const x of [{email:'changed@example.org'},{status:'unknown'},{provider:'monid'},{approval:'other'},{source:'other'}])
    assert.ok(!pair.verifiedProof({...r,...x},proofs));
});
test('no caller supplied recipients, identity substitutions or repeated approvals',async()=>{
  const actor={id:'33',role:'manager',sessionId:'session'};
  await assert.rejects(pair.approve(null,actor,{contacts:[p]}),/pair_actor/);
  await assert.rejects(pair.approve(null,{...actor,id:'34'},{}),/pair_actor/);
  const db={query:async sql=>{assert.doesNotMatch(sql,/INSERT|UPDATE/);return {rows:[{payload:{}}]};}};
  await assert.rejects(pair.approve(db,actor,{planHash:'stale'}),/pair_already_prepared/);
});
