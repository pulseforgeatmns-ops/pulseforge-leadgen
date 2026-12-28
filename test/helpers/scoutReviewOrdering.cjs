'use strict';
// Synthetic scheduler interventions. Never change a query result or grant a
// runtime client schema rights. A separate observer collects PostgreSQL PIDs.
const assert=require('node:assert/strict');
const lifecycle=require('../../services/scoutCandidateEvidenceLifecycle');
const driver=require('../../services/scoutAutonomousCycle');
const {candidateKey}=require('../../services/scoutCandidateTickets');
const {hash}=require('../../services/scoutBoundedAcquisitionBudget');
const identity=require('../../services/scoutIntakeIdentity');
const cases={
  'key-only':{form:'key'},
  'place-digest':{form:'place'},
  'business-digest':{form:'business'},
  'component-digests':{form:'triple'},
  'legacy-business':{form:'legacy'},
  'alias-profile':{form:'profile'},
  'other-key-same-profile':{form:'alias'},
  'missing-suite':{form:'unspecified',unit:true},
  'other-suite':{form:'suite',unit:true,independent:true},
  'other-location':{form:'elsewhere',independent:true},
  'other-company':{form:'foreign',independent:true},
  'other-tenant':{form:'key',independent:true,tenant:11},
  'queue-reference':{form:'queue'},
  'verification-first':{form:'profile',first:true},
  'review-first':{form:'place',open:true},
  'review-rolled-back':{form:'alias',open:true,cancel:true},
  'promotion-rolled-back':{form:'business',abort:true},
};
async function run(key,{sub,runtime,q,maple,cedar,guard,tick,fetched,hook,verify,counts}) {
  const plan=cases[key],tenant=plan.tenant||10;
  const name=maple.displayName.text,location=maple.formattedAddress,domain=new URL(maple.websiteUri).hostname;
  const event=async type=>(await q('SELECT payload FROM acquisition_outbound_events WHERE event_type=$1',
    ['scout_autonomous_'+type])).map(x=>x.payload);
  const writer=await runtime.connect();
  const pid=async db=>(await db.query('SELECT pg_backend_pid() pid')).rows[0].pid;
  const writerPid=await pid(writer);
  let promotionPid,waiting,order,packet,observed,forcedError;
  const isBlocked=async(waiter,holder)=>{
    const [row]=await q('SELECT pg_blocking_pids($1::integer) AS blockers',[waiter]);
    if(!row.blockers.includes(holder)) return false;
    observed={waiter,holder,blockers:row.blockers};
    return true;
  };
  async function action() {
    const [{candidates:[candidate]}]=await event('page');
    const {place,business,name:n,domain:d,premises}=candidate.identity;
    assert.equal(place,hash(maple.id));
    assert.equal(candidate.identity.candidateKey,candidateKey({placeId:maple.id}));
    const alias=candidateKey({placeId:cedar.id});
    const parts={
      key:{_operatorReviewCandidateKey:candidate.identity.candidateKey},
      alias:{name:name+' LLC',domain:'www.'+domain+'.',location:location.replace('Street','St')},
      suite:{name,domain,location:location.replace('Suite 4','Suite 5')},
      elsewhere:{name,domain,location:cedar.formattedAddress},
      foreign:{name:cedar.displayName.text,domain,location},
      unspecified:{name,domain,location:location.replace(', Suite 4','')},
    };
    packet=lifecycle.buildOperatorReviewPackage({
      company:{_operatorReviewCandidateKey:alias,...parts[plan.form]},admissionContext:{tenantId:String(tenant)}});
    // The standard writer always has a key. These variants deliberately
    // supply a different key and one more supported historical reference.
    const forms={
      place:{identity:{place}},business:{identity:{business}},
      triple:{identity:{name:n,domain:d,premises}},
      legacy:{identity:{business:hash([identity.name(name,location),domain+'.',identity.postal(location).key])}},
      profile:{candidate:{name:name+' Ltd.',domain,location}},
      queue:{queueId:(await event('admission'))[0].queueId},
    };
    Object.assign(packet,forms[plan.form]);
    return lifecycle.persistOperatorReviewAction(writer,tenant,packet);
  }
  const deadline=()=>process.hrtime.bigint()+1500000000n;
  if(plan.first) verify(async()=>{
    assert.ok((await action()).created);
    order='early-review';
  });
  else if(plan.open) {
    // The review is inserted before the promotion's last read but visible
    // only once PostgreSQL has actually blocked the promotion on this writer.
    const confirm=driver.confirm;
    sub.mock.method(driver,'confirm',async(db,...rest)=>{
      promotionPid=await pid(db);
      await writer.query('BEGIN');
      assert.ok((await action()).created);
      waiting=(async()=>{
        const end=deadline();
        while(process.hrtime.bigint()<end && !await isBlocked(promotionPid,writerPid)) {}
        order=observed?'promotion-waited':'no-promotion-wait';
        await writer.query(plan.cancel?'ROLLBACK':'COMMIT');
      })();
      return confirm(db,...rest);
    });
  } else hook(async c=>{
    if(order || !(await c.query("SELECT 1 FROM acquisition_outbound_events WHERE event_type='scout_autonomous_handoff'")).rowCount) return;
    promotionPid=await pid(c);
    assert.notEqual(promotionPid,writerPid);
    let done=false;
    waiting=action().finally(()=>{done=true});
    const end=deadline();
    while(!done && process.hrtime.bigint()<end && !await isBlocked(writerPid,promotionPid)) {}
    order=observed?'writer-waited':done?'independent':'timeout';
    if(plan.abort) {
      try {await c.query('SELECT 1/0')} catch(err) {forcedError=err.code;throw err}
    }
  });
  let code=null;
  try {
    try {await tick(0)} catch(e) {
      code=e.code;
      if(code!=='bounded_commit_uncertain' && !code?.startsWith('scout_queue_')) throw e;
    }
    if(waiting) {
      const result=await waiting;
      if(!plan.open) assert.ok(result.created);
    }
  } finally {
    if(plan.open) await writer.query('ROLLBACK');
    writer.release();
  }
  const pending=await q("SELECT client_id,payload FROM agent_actions WHERE action_type='scout_acquisition_operator_review' AND status='pending'");
  const usage=await q("SELECT provider,status FROM api_usage_events WHERE usage ? 'cycleId' ORDER BY provider");
  const count=async table=>(await q('SELECT count(*)::int n FROM '+table))[0].n;
  const proof=await q("SELECT p.email_verified AS verified, (c.xmin=p.xmin AND h.xmin=p.xmin AND d.xmin=h.xmin AND o.xmin=h.xmin) AS atomic "+
    "FROM acquisition_outbound_events h JOIN prospects p ON p.id::text=h.payload->>'prospectId' "+
    "JOIN companies c ON c.id=p.company_id JOIN acquisition_candidate_decisions d ON d.id=h.payload->>'decisionId' "+
    "JOIN acquisition_outbound_events o ON o.event_type='scout_autonomous_outcome' AND o.payload->>'reason'='verified_internal_handoff' "+
    "WHERE h.event_type='scout_autonomous_handoff'");
  const record={key,tenant,order,observed,writerPid,promotionPid,code,forcedError,reviews:pending.length,usage,
    counts:counts(),reads:fetched.length,attempts:(await event('candidate')).length,
    prospects:await count('prospects'),companies:await count('companies'),promotions:(await event('promotion')).length,
    handoffs:(await event('handoff')).length,successes:(await event('outcome')).filter(x=>x.reason==='verified_internal_handoff').length,
    proof,external:guard.attempts(),outbound:await count('acquisition_outbound_items')};
  sub.diagnostic('ORDER_N '+JSON.stringify(record));
  assert.deepEqual(record.counts,[1,1,1]);
  assert.deepEqual([record.reads,record.attempts,record.external,record.outbound],[2,1,0,0]);
  assert.deepEqual(usage,['bouncer','google_places','hunter'].map(provider=>({provider,status:'ok'})));
  assert.deepEqual(pending,plan.cancel?[]:[{client_id:tenant,payload:{...packet,actionType:lifecycle.OPERATOR_ACTION_TYPE}}]);
  if(plan.abort) assert.equal(forcedError,'22012');
  assert.equal(order,plan.first?'early-review':plan.open?'promotion-waited':plan.independent?'independent':'writer-waited');
  const winner=Number(!plan.abort && !plan.first && (!plan.open || Boolean(plan.cancel)));
  assert.deepEqual([record.prospects,record.companies,record.promotions,record.handoffs,record.successes],Array(5).fill(winner));
  assert.deepEqual(proof,winner?[{verified:true,atomic:true}]:[]);
}
module.exports={cases,run};
