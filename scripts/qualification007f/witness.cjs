'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const hash = data => createHash('sha256').update(String(data)).digest('hex');
const root = path.join(__dirname,'C');
const dir = path.join(__dirname,'evidence');
const publicObject = name => {
  assert.match(name, /^[a-z_0-9]+$/);
  return 'public."' + name + '"';
};

module.exports = async ({read, runtime, config, report}) => {
  const url = new URL(config.DATABASE_URL);
  assert.equal(url.hostname,'127.0.0.1');
  assert.equal(url.username,'pulseforge_runtime');
  const [database] = await read('SELECT current_database() name, inet_server_port() port, pg_postmaster_start_time() started');
  const [run, driver] = fs.readFileSync(path.join(__dirname,'binding'),'utf8').trim().split('\n');
  assert.match(run,/^[a-zA-Z0-9-]+$/);
  assert.ok(['original','supplemental'].includes(driver));
  const tag = { run, driver,
    database:hash(JSON.stringify(database)) };
  let appPid = null;
  const log = row => fs.appendFileSync(path.join(dir,'witness.jsonl'),
    JSON.stringify({...tag, appPid, time:Date.now(), ...row})+'\n');
  const sql = path.join(dir,'queries.jsonl');
  const queries = () => fs.existsSync(sql) ? fs.readFileSync(sql,'utf8').trim().split('\n').map(JSON.parse) : [];
  const inventory = (await read("SELECT tablename name FROM pg_tables WHERE schemaname='public' ORDER BY tablename"))
    .map(x=>x.name);
  const sequences = (await read("SELECT sequencename name FROM pg_sequences WHERE schemaname='public' ORDER BY sequencename"))
    .map(x=>x.name);
  const fingerprint = inventory.map(name => `SELECT '${name}' name, count(*)::int n,
      md5(coalesce(string_agg(to_jsonb(t)::text,chr(10) ORDER BY to_jsonb(t)::text),'')) digest,
      md5(coalesce(string_agg(t.xmin::text||'/'||t.ctid::text,chr(10)
         ORDER BY to_jsonb(t)::text,t.ctid),'')) physical
      FROM ${publicObject(name)} t`).join(' UNION ALL ');
  const sequenceSql = sequences.map(name => `SELECT '${name}' name,last_value::text,is_called FROM ${publicObject(name)}`).join(' UNION ALL ');
  let startup = 0;
  async function capture(stage) {
    const tables = (await read(fingerprint)).sort((a,b)=>a.name.localeCompare(b.name));
    const session = (await read('SELECT sid,sess,expire,xmin::text AS version,ctid::text AS tuple FROM session ORDER BY sid'))
      .map(row=>({sid:hash(row.sid), expires:new Date(row.expire).getTime()/1000, version:row.version, tuple:row.tuple,
        actor:row.sess.user?.id, tenant:row.sess.active_client_id,
        fields:Object.fromEntries(Object.entries(row.sess).map(([key,value])=>[key,hash(JSON.stringify(value))]))}));
    const users = await read(`SELECT id,last_login_at,md5((to_jsonb(t)-'last_login_at')::text) AS other,
       xmin::text AS version,ctid::text AS tuple FROM users t ORDER BY id`);
    const priority = await read('SELECT *,xmin::text AS version,ctid::text AS tuple FROM command_deck_domain_priority ORDER BY tenant_id,domain_id');
    const discovery = await read('SELECT *,xmin::text AS physical,ctid::text AS tuple FROM discovery_profiles ORDER BY id,version');
    const state={tables,session,users,priority,discovery,sequences:await read(sequenceSql)};
    log({kind:'snapshot',stage,sqlCount:queries().length,state});
    return state;
  }
  async function cold() {
    const baseline=await capture('cold');
    assert.equal(baseline.tables.length,181);
    assert.equal(baseline.priority.length,0);
    assert.equal(baseline.discovery.length,0);
    const objectives=await read(`SELECT tenant_id,status,title FROM operator_objectives
      WHERE title IN ('Goal 1','Goal 10') ORDER BY tenant_id`);
    assert.deepEqual(objectives,[
      {tenant_id:'1',status:'completed',title:'Goal 1'},
      {tenant_id:'10',status:'completed',title:'Goal 10'},
    ]);
    const brief=fs.readFileSync(root+'/utils/aoCommandDeckBrief.js','utf8');
    assert.ok(brief.includes('Have Mike start the Manchester direct-mail route'));
    log({kind:'priority-inputs',objectives,briefDigest:hash(brief)});
    const {buildLivingWorkspaceProjection}=require(root+'/services/livingWorkspaceProjection');
    const client=await runtime.connect();
    try {
      await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      for (const tenant of ['10','1']) {
        const projection=await buildLivingWorkspaceProjection({
          req:{authenticatedUser:{role:'admin',active:true,client_id:10},query:{client_id:tenant}},pool:client,
        });
        assert.equal(projection.tenantId,tenant);
        assert.equal(projection.sources.missions.status,'available');
      }
      await client.query('COMMIT');
    } finally { client.release(); }
    assert.deepEqual(await capture('projection'),baseline);
  }
  let beforeStale, afterStale;
  const driverLog=(entry,page)=>{
    log({kind:'driver',entry});
    if(entry.cacheUnchanged) {
      afterStale=staleState(page).then(after=>{
        assert.deepEqual(after,beforeStale);
        assert.ok(after.selected?.startsWith('1:prospect:'));
        assert.equal(after.detail,'Person 1');
        log({kind:'stale-selection',outcome:entry.outcome, before:beforeStale,after});
      });
    }
  };
  async function staleState(page) {
    const view=await page.evaluate(()=>({
      selected:document.querySelector('.lw-object[aria-pressed=true]')?.dataset.objectId || null,
      detail:document.querySelector('.lw-detail h3')?.textContent || null,
      ids:[...document.querySelectorAll('.lw-object')].map(e=>e.dataset.objectId),
      cache:sessionStorage.getItem('pulseforge.commandDeck.lastSuccessful'),
    }));
    return {...view,cache:hash(view.cache)};
  }
  function observe(page) {
    if(driver==='supplemental') {
      const click=page.click.bind(page), select=page.select.bind(page);
      page.click=async (selector,...args)=>{
        const result=await click(selector,...args);
        if(selector==='.lw-object[data-object-id^="1:prospect:"]') beforeStale=await staleState(page);
        return result;
      };
      page.select=async (...args)=>{
        if(afterStale) { await afterStale; afterStale=null; }
        return select(...args);
      };
    }
    page.on('requestfailed', req => {
      log({kind:'browser-failure',path:new URL(req.url()).pathname,error:req.failure()?.errorText});
    });
    const shot=page.screenshot.bind(page);
    page.screenshot=async options=>{
      const name=path.basename(options.path,'.png');
      const view=await page.evaluate(()=>({
        tenant:document.querySelector('#pfTenantSelect')?.value || null,
        ids:[...document.querySelectorAll('.lw-object')].map(e=>e.dataset.objectId),
        selected:document.querySelector('.lw-object[aria-pressed=true]')?.dataset.objectId || null,
        detail:document.querySelector('.lw-detail h3')?.textContent || null,
        hidden:document.querySelector('#cdCanonicalLayer')?.hidden,
        mode:document.body.dataset.lwMode,
        width:innerWidth,height:innerHeight,
      }));
      log({kind:'view',name,view});
      await capture('view:'+name);
      return shot(options);
    };
  }
  async function finish() {
    const current=await capture('finished');
    const { seedDiscoveryProfiles }=require(root+'/packages/capabilities/discovery/seedProfiles');
    const { createPostgresDiscoveryProfileStore }=require(root+'/packages/capabilities/discovery/PostgresDiscoveryProfileStore');
    const definitions=seedDiscoveryProfiles();
    const visibility={};
    // Observe persisted profiles with a read-only client via the same SQL/read API.
    const reader=await runtime.connect();
    const prepared=process.env.PF_PREPARED_RUNTIME_SCHEMA;
    process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
    try {
      await reader.query('BEGIN READ ONLY');
      const readStore=createPostgresDiscoveryProfileStore(reader);
      for (const tenant of ['1','10']) {
        const expected=definitions.filter(p=>(p.tenantId==null||String(p.tenantId)===tenant)&&
          (!p.clientIds.length||p.clientIds.some(id=>String(id)===tenant))).map(p=>p.id).sort();
        const observed=(await readStore.list({tenantId:tenant,clientId:tenant})).map(p=>p.id).sort();
        assert.deepEqual(observed,expected);
        visibility[tenant]=observed;
      }
      await reader.query('COMMIT');
    } finally {
      if(prepared===undefined) delete process.env.PF_PREPARED_RUNTIME_SCHEMA;
      else process.env.PF_PREPARED_RUNTIME_SCHEMA=prepared;
      reader.release();
    }
    assert.deepEqual(await capture('final-projection'),current);
    assert.deepEqual(await report.recheck(),report.history);
    fs.writeFileSync(path.join(dir,'seeds.json'),JSON.stringify({definitions,visibility}));
    log({kind:'end',startups:startup,audit:report.audit,rollback:report.refusals.map(r=>r[1]),
      history:true});
  }
  return { driver,log,driverLog,cold,capture,observe,finish,
    env:{PF_007F_SQL:sql,PF_007F_TAG:JSON.stringify(tag)},
    async health(app) {
      const result=await app.request('/healthz');
      assert.equal(result.status,200);
      assert.equal(result.text,'ok');
      const observed=queries().findLast(x=>x.kind==='sql'&&x.request?.path==='/healthz');
      assert.ok(observed&&observed.pid!==appPid);
      appPid=observed.pid;
      await capture('startup:'+ ++startup);
    },
  };
};
