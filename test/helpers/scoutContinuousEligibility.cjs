'use strict';
// Synthetic interventions only. Every review is committed by a separate client.
const assert=require('node:assert/strict');
const {hash}=require('../../services/scoutBoundedAcquisitionBudget');
const {premisesKey}=require('../../services/scoutDiscoveryProtection');
const driver=require('../../services/scoutAutonomousCycle');

// Point, review representation and expected number of successful handoffs.
// All website examples require three captures followed by three replays.
const plan={
  'capture-nested':[2,'nested',0],
  'replay-profile':[4,'profile',0],
  'replay-fingerprint':[5,'triple',0],
  'replay-prior-domain':[5,'legacy',0],
  'replay-site-control':[5,'otherSite',1],
  'replay-unrelated':[4,'other',1],
  'lookup-bound':['lookup','profile',0],
  'lookup-queue':['lookup','queue',0],
  'verify-candidate':['verify','nested',0],
  'verify-foreign':['verify','other',1],
  'reservation-before':['before','placeId',0],
  'reservation-after':['after','legacy',0],
  'transaction-confirm':['confirm','business',0],
  'transaction-other':['confirm','other',1],
};

function setup(key,{sub,q,maple,cedar,guard}) {
  const [point,form,ok]=plan[key];
  const urls=['','facilities','locations/assembly'].map(x=>maple.websiteUri+x);
  const bodies=[
    '<p>We operate a manufacturing facility.</p><a href="/facilities">Facilities</a>',
    '<p>Our procurement director directly selects janitorial vendors.</p><a href="/locations/assembly">Location</a>',
    '<p>'+maple.displayName.text+'</p><address>'+maple.formattedAddress+'</address>',
  ];
  const events=async type=>(await q('SELECT payload FROM acquisition_outbound_events WHERE event_type=$1',
    ['scout_autonomous_'+type])).map(r=>r.payload);
  let payload,observed=0;
  async function hold() {
    const [{candidates:[{identity}]}]=await events('page');
    const name=maple.displayName.text,location=maple.formattedAddress;
    const domain=new URL(maple.websiteUri).hostname;
    assert.equal(identity.place,hash(maple.id));
    assert.equal(identity.business,premisesKey({name,location,domain}));
    const {candidateKey,place,business,premises}=identity;
    const canonical=require('../../services/scoutIntakeIdentity');
    const forms={
      nested:{identity:{candidateKey}},
      placeId:{candidate:{place_id:maple.id}},
      business:{identity:{business}},
      triple:{identity:{name:identity.name,domain:identity.domain,premises}},
      legacy:{identity:{business:hash([canonical.name(name,location),domain+'.',canonical.postal(location).key])}},
      profile:{company:{name:name+' Inc.',location,domain:'www.'+domain+'.'}},
      otherSite:{candidate:{name,domain,location:cedar.formattedAddress}},
      other:{identity:{place:hash(cedar.id)}},
    };
    assert.ok(place);
    if(form==='queue') payload={queueId:(await events('admission'))[0].queueId};
    else payload=forms[form];
    assert.ok(payload);
    assert.equal(observed++,0);
    await q("INSERT INTO agent_actions(client_id,action_type,payload,status) VALUES(10,'scout_acquisition_operator_review',$1,'pending')",[payload]);
  }
  async function page(url,n) {
    assert.equal(url.href,urls[(n-1)%3]);
    if(n===point) await hold();
    return {status:200,body:bodies[(n-1)%3]};
  }
  async function run(tick,fetched,counts) {
    if(point==='before'||point==='after') {
      const reserve=driver.reserve;
      sub.mock.method(driver,'reserve',async(...args)=>{
        const provider=args.at(-1);
        if(provider==='hunter' && point==='before') await hold();
        const receipt=await reserve(...args);
        if(provider==='hunter' && point==='after') await hold();
        return receipt;
      });
    }
    if(point==='confirm') {
      const confirm=driver.confirm;
      sub.mock.method(driver,'confirm',async(...args)=>{
        await hold();
        return confirm(...args);
      });
    }
    let code=null;
    try {await tick(0)} catch(error) {
      code=error.code;
      if(!code?.startsWith('scout_queue_')) throw error;
    }
    const pending=await q("SELECT payload FROM agent_actions WHERE status='pending' AND action_type='scout_acquisition_operator_review'");
    const usage=await q("SELECT provider,status FROM api_usage_events WHERE usage ? 'cycleId' ORDER BY provider");
    const rows=async table=>(await q('SELECT count(*)::int n FROM '+table))[0].n;
    const result={key,code,observed,reads:fetched.length,...counts(),usage,
      attempts:(await events('candidate')).length,admissions:(await events('admission')).length,
      prospects:await rows('prospects'),companies:await rows('companies'),promotions:(await events('promotion')).length,
      handoffs:(await events('handoff')).length,outcomes:(await events('outcome')).map(r=>r.reason),
      pending:pending.length,external:guard.attempts(),outbound:await rows('acquisition_outbound_items')};
    sub.diagnostic('M_PROOF '+JSON.stringify(result));
    assert.equal(observed,1);
    assert.deepEqual(pending,[{payload}]);
    assert.deepEqual([result.attempts,result.searches,result.external,result.outbound],[1,1,0,0]);
    const admitted=Number(ok || typeof point!=='number');
    const lookup=admitted && Number(!['before','after'].includes(point));
    const verification=lookup && Number(point!=='lookup');
    assert.deepEqual(fetched,[...urls,...urls].slice(0,admitted?6:point));
    assert.deepEqual([result.admissions,result.hunter,result.bouncer],[admitted,lookup,verification]);
    assert.deepEqual([result.prospects,result.companies,result.promotions,result.handoffs],[ok,ok,ok,ok]);
    assert.equal(result.outcomes.length,1);
    assert.equal(result.outcomes[0]==='verified_internal_handoff',Boolean(ok));
    const bills=[{provider:'google_places',status:'ok'}];
    if(lookup || point==='after') bills.push({provider:'hunter',status:lookup?'ok':'reserved'});
    if(verification) bills.unshift({provider:'bouncer',status:'ok'});
    assert.deepEqual(usage,bills);
  }
  return {page,run,lookup:point==='lookup'?hold:null,verify:point==='verify'?hold:null};
}
module.exports={plan,setup};
