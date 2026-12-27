'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { fixture, target } = require(path.join(process.env.PF_008A_X, 'fixture.cjs'));
const { login, activePath, contextPath, envelope, openPath, askPath } = target('./scripts/qualification007y/http.cjs');
const { campaigns } = require('./fixture.cjs');
const lane = process.env.PF_008A_LANE;
const deck = '/api/v1/command-deck';
const me = '/api/v1/workspace/me';
const empty = { status: 'Empty', count: 0 };
const unknown = { status: 'Unavailable', count: null };
const ten = { status: 'Present', count: 2 };
const objective = '30000000-0000-4000-8000-000000000010';
const { history } = target('./scripts/qualification007z/probe.cjs');

async function prepare(f) {
  await f.db.query(`INSERT INTO clients(id,name,slug,active,operator_switchable)
    VALUES (110,'Independent workspace','independent',true,false);
    INSERT INTO campaigns(client_id) VALUES(10),(10),(110);
    INSERT INTO pending_comments(client_id,status,channel)
      VALUES(10,'pending','linkedin'),(10,'pending','facebook'),(10,'approved','facebook'),(110,'pending','linkedin');
    INSERT INTO content_recommendations(tenant_id,client_id,status,recommended_direction)
      VALUES ('10',10,'pending','Review the field guide'),('10',10,'refined','Check the comparison'),
        ('10',10,'rejected','Omitted rejected'),('110',110,'pending','Foreign suggestion'),
        ('10',110,'pending','Conflicting owner');
    INSERT INTO cie_interview_sessions(id,client_id) VALUES
      ('40000000-0000-4000-8000-000000000010',10),('40000000-0000-4000-8000-000000000110',110);
    INSERT INTO cie_business_blueprints(id,client_id,session_id,status,version)
      SELECT '50000000-0000-4000-8000-000000000010',client_id,id,'approved',client_id::text
      FROM cie_interview_sessions WHERE client_id IN (10,110);
    INSERT INTO content_publications(client_id,tenant_id,content_artifact_id,published_at)
      VALUES(10,'10','synthetic',now());
    INSERT INTO content_business_outcomes(client_id,tenant_id,publication_id,outcome_type,occurred_at)
      SELECT 10,'10',id,'other',now() FROM content_publications WHERE client_id=10;`);
  await f.db.query(`INSERT INTO sketch_sites(tenant_id,site_id,objective_id)
    VALUES ('10','same-site',$1),('110','same-site',$1),('110','foreign-only',$1)`, [objective]);
  await f.db.query("INSERT INTO tenant_workspaces (client_id, tenant_key, knowledge_namespace,mission_namespace,prospect_namespace,outcome_namespace,aim_namespace,campaign_namespace,memory_namespace,lifecycle) VALUES (10,'z10','k','m','p','o','a','c','s','campaign_active') ON CONFLICT(client_id) DO UPDATE SET lifecycle='campaign_active'");
  const { rows } = await f.db.query(`SELECT c.id,
    (SELECT count(*)::int FROM campaigns WHERE client_id=c.id) AS campaigns,
    (SELECT count(*)::int FROM pending_comments WHERE client_id=c.id AND status='pending') AS pending,
    (SELECT count(*)::int FROM content_recommendations WHERE client_id=c.id AND tenant_id=c.id::text
       AND status IN ('pending','refined')) AS recs,
    (SELECT count(*)::int FROM sketch_sites WHERE tenant_id=c.id::text) AS sites,
    (SELECT count(*)::int FROM cie_business_blueprints WHERE client_id=c.id AND status='approved') AS blueprints,
    (SELECT count(*)::int FROM content_business_outcomes WHERE client_id=c.id) AS business
    FROM clients c WHERE c.id IN (1,10,110) ORDER BY c.id`);
  f.save('sql', rows);
  assert.deepEqual(rows.map(r => Object.values(r)), [[1,0,0,0,0,0,0],[10,2,2,2,1,1,1],[110,1,1,1,2,1,0]]);
}
async function sequences(f) {
  return (await f.db.query("SELECT sequencename,last_value FROM pg_sequences WHERE schemaname='public' ORDER BY 1")).rows;
}
function unpack(model) {
  const domain = id => model.spatialOverview.domains.find(d => d.id === id);
  return { approvals: model.livingBrief.approvals, content: domain('content'), clients: domain('clients').drawer.objectives };
}
async function safe(call) {
  try { return await call(); } catch (error) { return { failed: error.message }; }
}
async function visit(r,id) {
  const results = {};
  for (const [key,url,body] of [
    ['active',activePath,{client_id:id}],['activate','/api/v1/tenant/activate',{client_id:id}],
    ['inspect','/api/clients/'+id+'/workspace'],['greeting','/api/v1/tenant/greeting'],
    ['context',contextPath],['me',me],['open',openPath,envelope(id)],
  ]) {
    const v = await safe(() => r(url,body));
    results[key] = { status: v.status || v.context?.tenantWorkspace, reasoning:v.reasoning, runtime:v.runtime,
      gates:v.gates, greeting:v.greeting, cta:v.cta, failed:v.failed, life:v.lifecycle?.stage, onboarding:v.opening?.onboarding };
  }
  return results;
}

async function interrupt(f,r) {
  const lock = await f.db.connect();
  let task;
  try {
    await lock.query('BEGIN');
    await lock.query('LOCK TABLE campaigns IN ACCESS EXCLUSIVE MODE NOWAIT');
    const { rows:[{pid}] } = await lock.query('SELECT pg_backend_pid() AS pid');
    task = safe(() => r(me));
    const until = Date.now()+15000;
    do {
      const {rows} = await f.runtime.query(`SELECT pid, pg_cancel_backend(pid) AS cancelled FROM pg_stat_activity
        WHERE datname=current_database() AND usename=current_user AND state='active' AND wait_event_type='Lock'
        AND $1=ANY(pg_blocking_pids(pid)) AND query LIKE '%FROM campaigns WHERE client_id = $1%'`,[pid]);
      if (rows.length) {
        assert.equal(rows.length,1);
        assert(rows[0].cancelled);
        f.save('cancel',rows);
        return await task;
      }
    } while (Date.now()<until);
    assert.fail('no controlled campaign reader');
  } finally {
    try { await lock.query('ROLLBACK'); } finally { lock.release(); }
  }
}

async function audit(f) {
  await f.verify('final');
  await f.stop();
  const trace = f.readTrace();
  const errors = trace.filter(q => q.sqlstate);
  const writes = trace.filter(q => ['INSERT','UPDATE','DELETE','COPY','MERGE'].includes(q.command));
  f.save('activity', { errors, writes });
  assert(trace.some(q => q.digest));
  assert.deepEqual(trace.filter(q => q.ddl), []);
  const allowed = ['session','clients','users','discovery_profiles','command_deck_domain_priority',
    'operator_contexts','operator_context_rebuild_events'];
  assert.deepEqual(writes.filter(w => w.affected && !allowed.includes(w.targets[0])), []);
  assert.equal(writes.filter(w => w.affected && w.targets[0]==='operator_contexts').length, 2);
  assert.equal(writes.filter(w => w.affected && w.targets[0]==='operator_context_rebuild_events').length, 2);
  return errors;
}
async function stable(f) {
  const rows = await f.snapshot('warm');
  const seq = await sequences(f);
  const pairs = await history(f);
  assert.equal(pairs.contexts.length,2);
  assert.equal(pairs.events.length,2);
  for (const [i,c] of pairs.contexts.entries()) {
    const e = pairs.events[i];
    assert.deepEqual([c.version,e.version,e.tenant_id,e.client_id,e.xid,e.at,e.prior,c.transient],
      [1,1,c.tenant_id,c.client_id,c.xid,c.at,null,false]);
  }
  return async () => {
    const final = await f.snapshot('final',rows);
    const after = await sequences(f);
    const delta = Object.keys(rows).filter(k=>JSON.stringify(rows[k])!==JSON.stringify(final[k]));
    f.save('comparison',{ delta,seq,after,pairs });
    assert.deepEqual(after,seq);
    assert.deepEqual(await history(f),pairs);
    assert.deepEqual(delta,[]);
    assert.deepEqual(Object.keys(final),Object.keys(rows));
    for (const [key,v] of Object.entries(final)) if (/outbound|email_events|provider_events|touchpoints/.test(key)) assert.equal(v.rows,0,key);
  };
}
const hidden = ['content_recommendations','sketch_sites','campaigns','cie_business_blueprints'];
async function hide(f,tables,restore=false) {
  for (const t of tables) {
    assert(hidden.includes(t));
    await f.db.query('ALTER TABLE '+(restore?t+'_held':t)+' RENAME TO '+(restore?t:t+'_held'));
  }
}
async function pending(f,restore=false) {
  await f.db.query('ALTER TABLE pending_comments RENAME COLUMN '+(restore?'held TO status':'status TO held'));
}

if (lane==='sources') test('008A | independent source truth through restricted Express', {timeout:120000}, async t => {
  const f = await fixture(t);
  await prepare(f);
  await f.start();
  await f.verify('before');
  const r = await login(f), other = await login(f), limited = await login(f,true);
  const ev = {};
  for (const [actor,order] of [[r,[1,10]],[other,[10,1]]]) {
    for (const id of order) {
      await actor(activePath,{client_id:id});
      await actor(deck);
      ev['visit'+Object.keys(ev).length] = await visit(actor,id);
    }
  }
  await limited('/api/clients/10/workspace',undefined,403);
  await limited(activePath,{client_id:10},403);
  await limited(openPath,envelope(10),403);
  const check = await stable(f);
  ev.full = unpack(await r(deck));
  ev.empty = unpack(await other(deck));
  const context = envelope(10);
  const { sessionId } = await r(openPath,context);
  const ask = async question => {
    const resp = await safe(() => r(askPath, { sessionId,question,context }));
    return { failed:resp.failed, same:resp.sessionId===sessionId, text:resp.prose,
      status:resp.context?.tenantWorkspace, meta:resp.structured?.metadata?.pendingCounts };
  };
  const question = 'do we have anything pending for approval?';
  ev.posts = await ask(question);
  const withoutEnvelope = async () => {
    const result = await r(askPath,{sessionId,question});
    assert.equal(result.sessionId,sessionId);
    return result.context.tenantWorkspace;
  };
  await hide(f,hidden);
  await pending(f);
  ev.missing = await visit(r,10);
  ev.fresh = (await other('/api/clients/110/workspace'));
  ev.noInputs = unpack(await r(deck));
  ev.during = await ask('Summarize the selected record.');
  ev.noQueue = await ask(question);
  ev.sessionOnly = await withoutEnvelope();
  ev.cie = await ask("What do you know about my business?");
  await pending(f,true);
  await hide(f,['campaigns','sketch_sites'],true);
  ev.mixed = await visit(r,10);
  ev.mixedDeck = unpack(await r(deck));
  await hide(f,['cie_business_blueprints','content_recommendations'],true);
  ev.returned = await ask('Summarize the selected record.');
  ev.sessionRecovered = await withoutEnvelope();
  ev.restored = unpack(await r(deck));
  await f.db.query('ALTER TABLE cie_business_blueprints RENAME COLUMN status TO held');
  ev.column = await safe(()=>r(me));
  await f.db.query('ALTER TABLE cie_business_blueprints RENAME COLUMN held TO status');
  await hide(f,['campaigns']);
  // A second owner relation with the same repository DDL has no manifest
  // privileges. No change to any role, ACL or preflight.
  await f.db.query(campaigns());
  assert.equal((await f.runtime.query("SELECT has_table_privilege('campaigns','SELECT') AS ok")).rows[0].ok,false);
  ev.denied = await safe(()=>r(me));
  await f.db.query('DROP TABLE campaigns');
  await hide(f,['campaigns'],true);
  ev.cancelled = await interrupt(f,r);
  ev.afterCancel = await r(me);
  await f.stop();
  await f.start();
  await f.verify('restarted');
  ev.restart = await visit(r,10);
  ev.again = unpack(await r(deck));
  f.save('observed',ev);
  const errors = await audit(f);
  await t.test('physical versions, sequences, protected and outbound history', check);
  await t.test('unbound outcomes never borrow publication outcomes or report zero',()=>{
    assert.deepEqual(ev.visit1.me.status.outcomes,unknown);
    assert.equal(ev.visit1.me.runtime.outcomes,null);
  });
  await t.test('campaign loss is not zero on any authenticated surface',()=>{
    for (const [key,v] of Object.entries(ev.missing)) assert.deepEqual(v.status?.campaigns,unknown,key);
    assert.equal(ev.missing.me.runtime.campaigns,null);
    assert.equal(ev.missing.me.life,'campaign_active');
  });
  await t.test('missing intelligence cannot start onboarding or unlock Max',()=>{
    assert.equal(ev.fresh.status.clientIntelligence.status,'Unavailable');
    assert.equal(ev.fresh.status.needsOnboarding,null);
    assert.equal(ev.fresh.greeting,null);
    for (const v of [ev.missing.me,ev.mixed.me,ev.column]) {
      assert.equal(v.status.clientIntelligence.present,null);
      assert.equal(v.status.clientIntelligence.approved,null);
      assert.equal(v.gates.maxUnlocked,false);
      assert.equal(v.gates.failure.code,'blueprint_unavailable');
      assert.equal(v.cta,null);
      assert.equal(v.reasoning.hasBlueprint,null);
      assert.notEqual(v.reasoning.readyForOnboarding,true);
    }
  });
  await t.test('interrupted and denied reads retain independent positive evidence',()=>{
    for(const [res,state] of [[ev.denied,'42501'],[ev.cancelled,'57014']]) {
      assert(errors.some(q=>q.sqlstate===state && q.tables[0]==='campaigns'));
      assert.deepEqual(res.status?.campaigns,unknown,state);
      assert.equal(res.status.clientIntelligence.approved,true);
    }
  });
  await t.test('both orders, empty, scoped recovery, restart and lifecycle floor',()=>{
    for(const k of ['visit1','visit2','restart','mixed']) for(const v of Object.values(ev[k])) {
      assert.deepEqual(v.status.campaigns,ten);
      if(k!=='mixed') assert.equal(v.status.clientIntelligence.approved,true);
    }
    for(const k of ['visit0','visit3']) for(const v of Object.values(ev[k])) {
      assert.deepEqual(v.status.campaigns,empty);
      assert.equal(v.status.clientIntelligence.status,'Not Started');
    }
    assert.deepEqual(ev.afterCancel.status.campaigns,ten);
  });
  await t.test('same Max conversation refreshes source status on each question',()=>{
    assert(ev.during.same && ev.returned.same);
    assert.deepEqual(ev.sessionOnly.campaigns,unknown);
    assert.deepEqual(ev.sessionRecovered.campaigns,ten);
    assert.deepEqual(ev.during.status.campaigns,unknown);
    assert.equal(ev.during.status.clientIntelligence.present,null);
    assert.deepEqual(ev.returned.status.campaigns,ten);
    assert.equal(ev.returned.status.clientIntelligence.approved,true);
  });
  await t.test('pending comments, legitimate zero and unavailable Max answer',()=>{
    assert.deepEqual(ev.empty.approvals,{pending:0});
    assert.deepEqual(ev.full.approvals,{pending:2});
    assert.equal(ev.noInputs.approvals,null);
    assert.equal(ev.posts.meta?.total,2);
    assert.match(ev.noQueue.text,/unavailable/i);
    assert.equal(ev.noQueue.meta.total,null);
    assert.match(ev.cie.text,/unavailable/i);
  });
  await t.test('unavailable recommendations have no false zero or steady summary',()=>{
    assert.deepEqual(ev.empty.content.drawer.snapshot.metrics.map(m=>m.value),[0,0]);
    for(const d of [ev.noInputs,ev.mixedDeck]){
      assert.deepEqual(d.content.drawer.snapshot.metrics.map(m=>m.value),[null,null]);
      assert.match(d.content.summary.compressed,/unavailable/i);
      assert.equal(d.content.priority,ev.full.content.priority);
    }
  });
  await t.test('recommended direction and exact tenant-client scope',()=>{
    for(const d of [ev.full,ev.restored,ev.again]){
      assert.deepEqual(d.content.drawer.recommendations.map(r=>r.title).sort(),['Check the comparison','Review the field guide']);
      assert.deepEqual(d.content.drawer.snapshot.metrics.map(m=>m.value),[2,2]);
    }
  });
  await t.test('Sketch distinguishes unavailable from empty and scoped binding',()=>{
    assert.equal(ev.noInputs.clients[0].sketchStatus,'Unavailable');
    assert.equal(ev.empty.clients[0].sketchStatus,'Empty');
    assert.deepEqual(ev.mixedDeck.clients[0].sketchStudio,{objectiveId:objective,siteId:'same-site'});
  });
});

if(lane==='desktop'||lane==='tablet') test('008A | live Command Deck at '+lane, {timeout:120000}, async t=>{
  const f = await fixture(t);
  const browser = target('puppeteer');
  const helpers = require(path.join(process.env.PF_008A_X,'helpers.cjs'));
  const viewport = lane==='desktop'?{width:1440,height:900}:{width:900,height:700};
  await prepare(f);
  await f.start();
  await f.verify('before');
  const b = await browser.launch({executablePath:process.env.CHROMIUM_PATH,headless:true,
    args:['--no-sandbox','--disable-dev-shm-usage','--disable-background-networking','--disable-component-update',
      '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1']});
  const child = b.process();
  let closed=false;
  t.after(async()=>{if(!closed)await b.close()});
  const errors=[],blocked=[];
  const page=await b.newPage();
  await page.setViewport(viewport);
  await page.emulateMediaFeatures([{name:'prefers-reduced-motion',value:'reduce'}]);
  const limited = await b.createBrowserContext();
  const home = await limited.newPage();
  await home.setViewport(viewport);
  const homeErrors = [];
  await helpers.login(home,f.origin,true,homeErrors,blocked);
  async function panel(name) {
    await home.goto(f.origin+'/dashboard?view='+name+'#pf-tab=home');
    await home.waitForSelector('#clientHomeRuntime:not([hidden])');
    const data = await home.evaluate(() => ({
      visibleActions: Array.from(document.querySelectorAll('#clientHomeActions a'))
        .filter(node=>node.getClientRects().length).map(node=>node.textContent),
      text: document.getElementById('clientHomeRuntime').textContent,
      body: document.getElementById('clientHomeBody').textContent,
      action: document.getElementById('clientHomeCta').hidden ? null : document.getElementById('clientHomeCta').textContent,
    }));
    f.save('home-'+name,{data,homeErrors});
    await home.screenshot({path:path.join(process.env.PF_007S_EVIDENCE,'home-'+name+'.png')});
    return data;
  }
  const initialHome = await panel('initial');
  await helpers.login(page,f.origin,false,errors,blocked);
  const capture=async name=>{
    await page.waitForSelector('#lwBusinessOrbit [data-domain-id=content] .node-note',{visible:true});
    const note=await page.$eval('#lwBusinessOrbit [data-domain-id=content] .node-note',n=>n.textContent);
    const shot=label=>page.screenshot({path:path.join(process.env.PF_007S_EVIDENCE,label+'.png')});
    await shot(name);
    await page.evaluate(()=>window.SpatialDeck.openDomainDrawer('content'));
    await page.waitForSelector('#cdDomainDrawerBody',{visible:true});
    const content=await page.$eval('#cdDomainDrawerBody',n=>n.innerText);
    await shot(name+'-content');
    await page.evaluate(()=>window.SpatialDeck.closeDomainDrawer());
    await page.evaluate(()=>window.SpatialDeck.openDomainDrawer('clients'));
    await page.waitForSelector('#cdDomainDrawerBody',{visible:true});
    const clients=await page.$eval('#cdDomainDrawerBody',n=>n.innerText);
    await shot(name+'-clients');
    await page.evaluate(()=>window.SpatialDeck.closeDomainDrawer());
    const brief = await page.waitForSelector('.lw-workspace-controls > button:last-child');
    await brief.focus();
    await page.keyboard.press('Enter');
    await page.waitForSelector('.lc-brief',{visible:true});
    const approvals=await page.$eval('#lcBriefLines',n=>n.innerText);
    await shot(name+'-brief');
    await page.focus('.lw-close-brief');
    await page.keyboard.press('Enter');
    return {note,content,clients,approvals};
  };
  async function initialize(id) {
    const version = await page.evaluate(async (url,body)=>{
      const res=await fetch(url,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)});
      return (await res.json()).operatorContext?.version;
    },openPath,envelope(id));
    assert.equal(version,1);
  }
  await initialize(1);
  const blank=await capture('empty');
  await helpers.change(page,'10');
  await initialize(10);
  const full=await capture('full');
  const check=await stable(f);
  await hide(f,hidden);
  await pending(f);
  await page.reload();
  await helpers.core(page,'10');
  const missing=await capture('missing');
  const open = helpers.detect(page,openPath);
  await page.click('#cdSpatialMax');
  const response = await open;
  assert.equal(response.status(),200);
  const conversation = (await response.json()).sessionId;
  assert(conversation);
  await helpers.ready(page);
  async function askVisible(question, name) {
    const result = await helpers.ask(page,conversation,question);
    await page.waitForFunction(text => document.getElementById('mxThread').innerText.includes(text),{},
      result.prose.split('\n')[0]);
    await page.screenshot({path:path.join(process.env.PF_007S_EVIDENCE,name+'.png')});
    return result;
  }
  const question = 'do we have anything pending for approval?';
  const queue = await askVisible(question, 'max-missing');
  const blueprint = await askVisible('What do you know about my business?', 'max-blueprint');
  const lostHome = await panel('missing');
  await limited.close();
  await hide(f,hidden,true);
  await pending(f,true);
  const recovered = await askVisible(question, 'max-recovered');
  await f.verify('before-restart');
  await f.stop();
  await f.start();
  await f.verify('after-restart');
  await page.reload();
  await helpers.core(page,'10');
  const restored=await capture('restored');
  f.save('browser',{blank,full,missing,restored,errors,blocked,viewport,version:await b.version()});
  await b.close();
  closed=true;
  assert(child.exitCode!==null||child.signalCode!==null);
  await audit(f);
  await t.test('visible pending, zero and unavailable approval counts',()=>{
    assert.match(queue.prose,/unavailable/i);
    assert.equal(queue.structured.metadata.pendingCounts.total,null);
    assert.match(blueprint.prose,/unavailable/i);
    assert.equal(recovered.structured.metadata.pendingCounts.total,2);
    assert.deepEqual(recovered.context.tenantWorkspace.campaigns,ten);
    assert.match(blank.approvals,/0 pending/);
    assert.match(full.approvals,/2 pending/);
    assert.match(missing.approvals,/approval queue is temporarily unavailable/);
    assert.match(restored.approvals,/2 pending/);
  });
  await t.test('content availability, direction and tenant identity',()=>{
    assert.match(missing.note,/unavailable/i);
    assert.match(missing.content,/unavailable/i);
    assert.doesNotMatch(missing.content,/Recommendations\s*0|Needs decision\s*0/i);
    assert.doesNotMatch(missing.content,/0\s*(Recommendations|Needs decision)/i);
    assert.match(full.content,/Review the field guide/);
    assert.doesNotMatch(full.content,/Conflicting owner|Foreign suggestion/);
    assert.match(restored.content,/Check the comparison/);
  });
  await t.test('Sketch evidence and application restart',()=>{
    assert.match(full.clients,/Open Sketch Studio/);
    assert.match(missing.clients,/Sketch.*unavailable/i);
    assert.doesNotMatch(missing.clients,/Open Sketch Studio/);
    assert.match(restored.clients,/Open Sketch Studio/);
    assert.deepEqual(errors,[]);
  });
  await t.test('client Home keeps real zeros and does not restart onboarding on read failure',()=>{
    assert.match(initialHome.text,/Campaigns0/);
    assert.match(initialHome.text,/OutcomesUnavailable/);
    assert.match(lostHome.text,/CampaignsUnavailable/);
    assert.match(lostHome.text,/Business BlueprintUnavailable/);
    assert.equal(lostHome.action,null);
    assert.deepEqual(lostHome.visibleActions,[]);
    assert(initialHome.visibleActions.includes('Begin Client Intelligence'));
    assert.deepEqual(homeErrors.filter(e => e !== 'external request cdn.jsdelivr.net'),[]);
    assert.match(lostHome.body,/unavailable/i);
  });
  await t.test('unchanged rows, versions and sequences',check);
});
