'use strict';

const guard=require('./helpers/denyExternalProviders.cjs');
const test=require('node:test');
const assert=require('node:assert/strict');
const {createHash}=require('node:crypto');
const {verify}=require('../services/scoutAutonomousSources');
const web=require('../services/scoutCommercialEvidenceCollection');
const {read}=require('../services/scoutSourceFailure');
const {hash}=require('../services/scoutBoundedAcquisitionBudget');

const root='https://maple.example.org/';
const www='https://www.maple.example.org/';
const office='Maple Offices operates a commercial office building at 44 Elm Street, Bedford, NH 03110.';
const buyer='Our facilities director manages janitorial contracts.';
const html='<p>'+office+' '+buyer+'</p>';
const page=(body=html)=>({status:200,body});
const moved=(location,status=301)=>({status,headers:{location},body:html});
const unavailable={code:'scout_queue_source_unavailable'};
const epoch=Date.parse('2027-01-04T22:01:00Z');

function fixture(t,replies,{website=root,stop,privateAt}={}) {
  const domain=new URL(website).hostname.replace(/^www\./,'');
  const candidate={companyName:'Maple Offices',website,domain,address:'44 Elm Street, Bedford, NH 03110',
    businessStatus:'OPERATIONAL'};
  const requests=[],lookups=[];
  let checks=0;
  const beforeRead=async()=>{
    if(++checks===stop) throw Object.assign(Error('held'),{code:'scout_queue_intake_history'});
    return {now:new Date(epoch+checks)};
  };
  const resolve=web.resolvePublicHost;
  t.mock.method(web,'resolvePublicHost',async host=>{
    lookups.push(host);
    assert.equal(lookups.length,checks,'each DNS resolution follows a fresh preflight');
    const ips=[{address:'93.184.216.34',family:4}];
    if(privateAt===checks) ips.push({address:'10.0.0.1',family:4});
    return resolve(host,async()=>ips);
  });
  t.mock.method(web,'httpsTransport',async(url,ip)=>{
    assert.equal(ip.address,'93.184.216.34');
    assert.equal(url.hostname,lookups.at(-1));
    requests.push(url.href);
    assert.equal(requests.length,checks);
    assert.ok(replies[requests.length-1],'no extra request or blind retry');
    return replies[requests.length-1];
  });
  const run=()=>verify({candidate,beforeRead,previousAuthority:'a'.repeat(64),vertical:'commercial_office',
    scope:{cities:['Bedford'],segment:'managed_facilities'}});
  return {run,requests,lookups};
}

for(const [label,website,location,target,status] of [
  ['add www',root,www,www,301],
  ['remove www',www,root,root,308],
  ['absolute path',root,'/office/',root+'office/',301],
  ['relative path',root+'nh/index','building/',root+'nh/building/',308],
]) test('verified permanent move, '+label,async t=>{
  const move=moved(location,status);
  const f=fixture(t,[move,page(),move,page()],{website});
  const {packet,verified}=await f.run();
  assert.deepEqual(f.requests,[website,target,website,target]);
  assert.equal(packet.company.domain,'maple.example.org');
  assert.deepEqual(verified.captures,[html]);
  const stamp=new Date(epoch+2).toISOString();
  const sha=createHash('sha256').update(html).digest('hex');
  const [s]=verified.sources;
  assert.equal(s.sourceUrl,target);
  assert.equal(s.capturedAt,stamp);
  assert.equal(s.snapshotSha256,sha);
  assert.equal(s.sourceRecordId,'capture_'+hash([target,stamp,sha]));
});

test('direct source still uses one capture and one strict replay',async t=>{
  const f=fixture(t,[page(),page()]);
  await f.run();
  assert.deepEqual(f.requests,[root,root]);
});

test('relative location links resolve against the final directory and are replayed once',async t=>{
  const move=moved(www+'nh/');
  const entry=page('<p>We operate a commercial office building. '+buyer+'</p><a href="locations">Locations</a>');
  const site=page('<h2>Maple Offices</h2><address>44 Elm Street, Bedford, NH 03110</address>');
  const f=fixture(t,[move,entry,site,move,entry,site]);
  const {verified}=await f.run();
  const urls=[www+'nh/',www+'nh/locations'];
  assert.deepEqual(verified.sources.map(s=>s.sourceUrl),urls);
  assert.deepEqual(f.requests,[root,...urls,root,...urls]);
});

for(const [label,response,website] of [
  ['foreign',moved('https://outside.example.org/')],
  ['suffix trap',moved('https://maple.example.org.outside.org/')],
  ['subdomain',moved('https://mail.maple.example.org/')],
  ['shared path',moved('/second'),'https://cloveronline.com/first'],
  ['hosted builder',moved('/second'),'https://maple.wordpress.com/first'],
  ['downgrade',moved('http://maple.example.org/')],
  ['port',moved('https://maple.example.org:444/')],
  ['credentials',moved('https://user:secret@maple.example.org/')],
  ['IP literal',moved('https://127.0.0.1/')],
  ['scheme-relative',moved('//www.maple.example.org/')],
  ['ambiguous slash',moved('/\\other.net/')],
  ['encoded separator',moved('/%2Foutside')],
  ['parent traversal',moved('/../office')],
  ['query',moved('/office?secret=yes')],
  ['fragment',moved('/office#section')],
  ['action route',moved('/account/unsubscribe/')],
  ['malformed',moved('https:///office')],
  ['whitespace',moved('/office\r\nlocation: /other')],
  ['missing',moved(undefined)],
  ['multiple',moved(['/office','/another'])],
  ['duplicate header',{...moved('/office'),ambiguousLocation:true}],
  ['oversized location',moved('/'+'a'.repeat(513))],
  ['oversized response',{...moved('/office'),body:'a'.repeat(262145)}],
  ['self',moved(root)],
  ['302',moved(www,302)],['303',moved(www,303)],['307',moved(www,307)],
]) test('refuse '+label+' before another lookup',async t=>{
  const f=fixture(t,[response],{website});
  await assert.rejects(f.run(),err=>{
    assert.equal(err.code,unavailable.code);
    assert.deepEqual(err.sourceFailure,{stage:'source_http',httpStatus:response.status,networkCode:null});
    return true;
  });
  assert.deepEqual(f.requests,[website||root]);
  assert.equal(f.lookups.length,1);
});

for(const [why,target] of [['loop',root],['chain',www+'new/']]) test('no third request on '+why,async t=>{
  const f=fixture(t,[moved(www),moved(target)]);
  await assert.rejects(f.run(),unavailable);
  assert.deepEqual(f.requests,[root,www]);
});

for(const n of [2,3,4]) test('hold at preflight '+n+' stops before DNS',async t=>{
  const f=fixture(t,[moved(www),page(),moved(www),page()],{stop:n});
  await assert.rejects(f.run(),{code:'scout_queue_intake_history'});
  assert.equal(f.requests.length,n-1);
  assert.equal(f.lookups.length,n-1);
});

for(const n of [2,4]) test('mixed public/private DNS response at request '+n+' blocks the read',async t=>{
  const f=fixture(t,[moved(www),page(),moved(www),page()],{privateAt:n});
  await assert.rejects(f.run(),err=>err.sourceFailure?.stage==='source_dns' && err.code==='destination_not_public');
  assert.equal(f.requests.length,n-1);
});

for(const [label,replay] of [
  ['removed',[page()]],['changed host/path',[moved(www+'other/')]],['changed status',[moved(www,308)]],
  ['foreign',[moved('https://outside.example.org/')]],['second redirect',[moved(www),moved('/changed')]],
  ['changed body',[moved(www),page(html+' ')]],
]) test('refuse replay with '+label,async t=>{
  const f=fixture(t,[moved(www),page(),...replay]);
  await assert.rejects(f.run(),err=>err.sourceFailure?.stage==='source_replay' &&
    [unavailable.code,'scout_queue_source_changed'].includes(err.code));
  assert.deepEqual(f.requests,[root,www,root,www].slice(0,2+replay.length));
});

for(const [label,body] of [
  ['wrong business',html.replace('Maple Offices','Other Company')],
  ['wrong premises',html.replace('44 Elm','50 Main')],
  ['no buyer',html.replace(buyer,'Welcome.')],
]) test('redirect body cannot supply evidence for '+label,async t=>{
  const f=fixture(t,[moved(www),page(body)]);
  await assert.rejects(f.run(),err=>['scout_queue_intake_identity','scout_queue_insufficient_verified','scout_queue_premises'].includes(err.code));
  assert.deepEqual(f.requests,[root,www]);
});

test('a redirect consumes a slot within the existing four capture reads',async t=>{
  const links=page('<a href="/contact">Contact</a><a href="/locations">Locations</a><a href="/facilities">Facilities</a>');
  const f=fixture(t,[moved(www),links,page('Hello'),page('Hello')]);
  await assert.rejects(f.run(),{code:'scout_queue_intake_identity'});
  assert.deepEqual(f.requests,[root,www,www+'contact',www+'locations']);
});

test('no redirect following on the last capture slot',async t=>{
  const links=page('<a href="/contact">Contact</a><a href="/locations">Locations</a><a href="/facilities">Facilities</a>');
  const f=fixture(t,[links,page('Hello'),page('Hello'),moved(www)]);
  await assert.rejects(f.run(),unavailable);
  assert.deepEqual(f.requests,[root,root+'contact',root+'locations',root+'facilities']);
});

test('ordinary source reads remain strict even on a safe permanent move',async()=>{
  const stub={resolvePublicHost:async()=>({}),httpsTransport:async()=>moved(www)};
  for(const stage of ['source_http','source_replay'])
    await assert.rejects(read(stub,new URL(root),{responseBytes:262144},stage),unavailable);
});

test('an inconclusive redirected page never adds a guessed alias homepage',async t=>{
  const f=fixture(t,[moved(www+'offices/'),page('<p>Welcome</p>')]);
  await assert.rejects(f.run(),{code:'scout_queue_intake_identity'});
  assert.deepEqual(f.requests,[root,www+'offices/']);
});

test('a second move on a linked page cannot extend the single hop',async t=>{
  const f=fixture(t,[moved(www),page('<a href="/locations">Locations</a>'),moved('/office/')]);
  await assert.rejects(f.run(),unavailable);
  assert.deepEqual(f.requests,[root,www,www+'locations']);
});

test('a redirect back to an earlier captured page does not fetch it again',async t=>{
  const f=fixture(t,[page('<a href="/locations">Locations</a>'),moved(root)]);
  await assert.rejects(f.run(),unavailable);
  assert.deepEqual(f.requests,[root,root+'locations']);
});

test('a move on an observed location link is replayed before the final snapshots',async t=>{
  const entry=page('<p>We operate a commercial office building. '+buyer+'</p><a href="/locations">Locations</a>');
  const site=page('<h2>Maple Offices</h2><address>44 Elm Street, Bedford, NH 03110</address>');
  const move=moved('/bedford/');
  const f=fixture(t,[entry,move,site,move,entry,site]);
  const {verified}=await f.run();
  assert.deepEqual(f.requests,[root,root+'locations',root+'bedford/',root+'locations',root,root+'bedford/']);
  assert.deepEqual(verified.sources.map(s=>s.sourceUrl),[root,root+'bedford/']);
});

test('duplicate Location fields are detected even when Node exposes only the first header',async t=>{
  const {EventEmitter}=require('node:events');
  const {mock}=t;
  for(const key of ['HTTPS_PROXY','https_proxy']) {
    const saved=process.env[key];
    delete process.env[key];
    t.after(()=>{if(saved!==undefined) process.env[key]=saved});
  }
  mock.method(require('node:https'),'request',(url,options,cb)=>{
    const req=new EventEmitter();
    req.end=()=>{
      const res=Object.assign(new EventEmitter(),{statusCode:301,headers:{location:www},
        headersDistinct:{location:[www,'https://other.example.org/']}});
      cb(res);
      res.emit('end');
    };
    return req;
  });
  const result=await web.httpsTransport(new URL(root),{address:'93.184.216.34'},{timeoutMs:500,responseBytes:1024});
  assert.equal(result.ambiguousLocation,true);
});
test.after(()=>assert.equal(guard.attempts(),0));
