'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const { AO_CRM_OUTCOMES, AO_CRM_NEXT_ACTIONS } = require('../utils/aoCrmTypes');
const { AO_ACCOUNT_FLAG_REASONS } = require('../utils/aoAccountFlagTypes');

function fixture() {
  const accounts = ['Northline Dental','Elm Street Offices','Granite Day School','Oak & Pine','Civic Arts'].map((name,i) => ({
    id:'p'+i, name, action:['follow_up','visit','call','research_contact','email'][i], task:100+i,
    segment:['Dental practice','Professional offices','Education','Property management','Nonprofit'][i],
    status:'ready_to_call', today:i===1, overdue:i===0, help:i===3, available:i!==4, canDial:i<2,
  }));
  const data = { scope:'10/24/0', acting:false, date:'2027-01-05', owner:'24', name:'Sam Murphy',
    greeting:'Good morning, Sam.', active:true, accounts, queue:['p0','p1','p2','p3'],
    outcomes:AO_CRM_OUTCOMES, nextActions:AO_CRM_NEXT_ACTIONS, reasons:AO_ACCOUNT_FLAG_REASONS,
    conversations:[{ id:'p1', session:'s1', preview:'Ask when the service contract renews.' },
      { id:'p2',session:'s2',preview:'Confirm who manages the facilities team.' }] };
  const posts = [], saved = new Map();
  let denied = false;
  const server = http.createServer(async (req,res) => {
    const url = req.url;
    if (url === '/ao/workspace' || url.startsWith('/public/ao-workspace/') || url.startsWith('/shared/aoImpersonationBanner.')) {
      const file = url === '/ao/workspace' ? 'ao-workspace/index.html' : url.replace(/^\/public\//,'').replace(/^\//,'');
      const root = path.resolve(__dirname,'../public');
      const asset = path.resolve(root,file);
      if (!asset.startsWith(root + path.sep) || !fs.existsSync(asset)) return res.writeHead(404).end();
      res.setHeader('Content-Type',({'.js':'text/javascript','.css':'text/css','.html':'text/html'})[path.extname(file)]+'; charset=utf-8');
      return res.end(fs.readFileSync(asset));
    }
    res.setHeader('Content-Type','application/json');
    const json = body=>res.end(JSON.stringify(body));
    if (url === '/api/v1/admin/impersonation') return json({ impersonation:{active:false} });
    if (denied) return res.writeHead(403).end();
    if (url === '/ao/api/workspace') return json(data);
    if (req.headers['x-ao-workspace'] !== data.scope) return res.writeHead(403).end();
    let buf = '';
    for await (const part of req) buf += part;
    const body = buf ? JSON.parse(buf) : {};
    if (req.method === 'POST') posts.push({ url,body });
    const id = url.split('/')[5];
    if (url === '/ao/api/crm/accounts/'+id) return json({
      mailbox:id==='p1' ? {address:'tony@goanchorcleaning.com',connected:true} : {address:'tony@goanchorcleaning.com',connected:false},
      prospect_id:id, emailReviewEnabled:id==='p1', summary:{ assigned_ao_id:24, address:'Manchester, NH', why_account_matters:'Review the renewal timeline.' },
      contact:{ name:'Alex Taylor', role:'Office manager', phone:accounts.find(a=>a.id===id)?.canDial ? '6035550123' : null, email:'alex@example.test' },
      sales_state:{ current_status:'contacted' }, history:[{ activity_type:'call', created_at:'2027-01-04', notes:'<img onerror=alert(1)> Call back after 3.' }],
    });
    if (url.endsWith('/replies')) return json({replies:[{subject:'<img onerror=alert(1)>',message:'Thursday works.',receivedAt:'2027-01-05T14:00:00Z'}]});
    if (url.endsWith('/phone')) return json({tel:null});
    if (url.endsWith('/prospect-brief')) return json({ session_id:'s0', prospect_id:body.prospect_id, brief:'Check the renewal timeline before discussing scope.' });
    if (url.endsWith('/conversations/s1')) return json({conversation:{session_id:'s1',prospect_id:'p1',status:'active',messages:[{role:'max',content:'Office renewal'}]}});
    if (url.endsWith('/max/ask')) return json({session_id:body.session_id,reply:'Ask about their current provider.'});
    if (url.endsWith('/outcome')) {
      if (body.notes === 'reassigned') {
        data.accounts = data.accounts.filter(a=>a.id!==id);
        data.queue = data.queue.filter(k=>k!==id);
        data.conversations = data.conversations.filter(c=>c.id!==id);
        return res.writeHead(409).end('{"code":"AO_WORK_CHANGED"}');
      }
      if (body.notes === 'fail') return res.writeHead(503).end('{"error":"private DB error"}');
      data.queue = data.queue.filter(k=>k!==id);
      return json({ok:true});
    }
    if (url.endsWith('/flag-for-jake')) return json({duplicate:true,flag:{id:2}});
    if (url.endsWith('/followup/drafts')) return json({drafts:saved.has(id) ? [saved.get(id)] : []});
    if (url.endsWith('/email/assist')) {
      if (body.question==='slow') await new Promise(resolve=>setTimeout(resolve,600));
      if (body.question==='advice') return json({reply:'Keep the appointment time.'});
      return json({reply:'A little shorter.',suggestion:{message:'Hello Alex, Thursday at 4?'}});
    }
    if (url.endsWith('/email/review')) return json({allowed:true,token:'t',from:'sam@example.test',to:body.to});
    if (url.endsWith('/email/save')) {
      saved.set(id,{subjectLine:body.subject,emailDraft:body.message,approvalPath:'Review required'});
      return json({ok:true});
    }
    res.writeHead(404).end();
  });
  return { server, posts, deny:()=>{denied=true;} };
}

test('AO workspace on desktop, tablet and phone with isolated CRM and Max responses', {timeout:150000, skip: process.env.AO_WORKSPACE_BROWSER_TEST !== '1' && process.env.AO_TEST_PLAYWRIGHT !== '1'}, async t => {
  const {server, posts, deny} = fixture();
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(()=>server.close());
  const base = 'http://127.0.0.1:'+server.address().port;
  const local = process.env.AO_TEST_PLAYWRIGHT === '1';
  const browser = local ? await require('playwright').chromium.launch({channel:'chrome',headless:true})
    : await require('./helpers/puppeteerTestBrowser').launchTestBrowser(require('puppeteer'));
  t.after(()=>browser.close());
  const page = await browser.newPage();
  const errors = [];
  page.on('pageerror',err=>errors.push(err.message));
  page.setDefaultTimeout(10000);
  const resize = (width,height) => local ? page.setViewportSize({width,height}) : page.setViewport({width,height});
  async function checkWidth() {
    assert.ok(await page.evaluate(()=>{
      const hero = document.querySelector('.hero');
      const dock = document.querySelector('#dock');
      return dock.getBoundingClientRect().bottom <= innerHeight + 1 &&
        (!hero || hero.querySelector('.actions').getBoundingClientRect().bottom <= hero.getBoundingClientRect().bottom);
    }), 'Max and hero actions fit without clipping');
    assert.deepEqual(await page.evaluate(()=>['body','#app','#view','header','footer','nav','dialog[open]'].filter(s=>{
      const el = document.querySelector(s);
      return el && el.scrollWidth > el.clientWidth+1;
    })),[]);
  }
  const wait = selector=>page.waitForSelector(selector);
  const ready = ()=>wait('#app:not([aria-busy])');
  const click = async s=>{ await page.click(s); await ready(); };
  const type = async (sel,text)=>{ await page.click(sel); await page.keyboard.type(text); };
  const act = key=>'[data-act="'+key+'"]';
  const text = sel=>page.evaluate(s=>document.querySelector(s).innerText,sel);

  await resize(1440,900);
  await page.goto(base+'/ao/workspace');
  await wait('.hero'); await ready(); await checkWidth();
  assert.equal(posts.length,0);
  assert.match(await text('.hero'),/Northline Dental/);
  assert.match(await text('.hero'),/Phone/);
  assert.match(await text('.hero'),/Email/);
  await click('.hero '+act('dial'));
  assert.match(await text('#notice'),/unavailable/);
  await click('.hero '+act('email'));
  assert.match(await text('dialog'),/Northline Dental/i);
  await type('[name=message]','Confirm entrance');
  await click(act('close'));
  await type('#prompt','Max, can you open the email?');
  await click('#ask .primary');
  assert.equal(await page.evaluate(()=>document.querySelector('[name=message]').value),'Confirm entrance');
  await click(act('discard'));
  await click(act('home'));
  await type('#prompt','Open the email');
  await click('#ask .primary');
  assert.match(await text('dialog'),/Which account/);
  await type('#email-search','Elm');
  await click('dialog [data-id=p1]');
  assert.match(await text('dialog'),/Elm Street Offices/i);
  assert.equal(await page.evaluate(()=>document.querySelector('[name=message]').value),'');
  await click(act('close'));
  await click(act('home'));
  assert.equal(posts.length,0);
  await resize(1024,768); await checkWidth();
  await resize(320,640); await checkWidth();
  await resize(390,844); await checkWidth();
  await click(act('brief'));
  await checkWidth();
  assert.equal(posts.at(-1).body.prospect_id,'p0');
  assert.match(await text('#thread'),/renewal timeline/);
  assert.equal(await page.evaluate(()=>document.querySelectorAll('main img').length),0);
  await type('#prompt','Who should I ask for?'); await click('#ask .primary');
  assert.equal(posts.at(-1).body.session_id,'s0');
  assert.equal(posts.at(-1).body.prospect_id,'p0');
  await click('#thread '+act('chat'));
  await click(act('dial')); assert.match(await text('#notice'),/unavailable/);
  await click(act('outcome')); await checkWidth();
  await type('[name=notes]','Discussed renewal');
  await click(act('close'));
  await click(act('accounts')); await click('[data-id=p1]');
  await click(act('chat')); assert.match(await text('#thread'),/Office renewal/);
  assert.doesNotMatch(await text('#thread'),/current provider/);
  await click('#thread '+act('chat')); await click(act('outcome'));
  assert.equal(await page.evaluate(()=>document.querySelector('[name=notes]').value),'');
  await click(act('close')); await click(act('resume')); await click('[data-act=outcome][data-id=p0]');
  assert.equal(await page.evaluate(()=>document.querySelector('[name=notes]').value),'Discussed renewal');
  await page.evaluate(()=>{
    document.querySelector('[name=outcome]').value='interested';
    document.querySelector('[name=next_action]').value='follow_up';
    document.querySelector('[name=next_action_date]').value='2027-01-07';
    document.querySelector('[name=notes]').value='fail';
  });
  await click('#confirm');
  assert.match(await text('dialog'),/Couldn’t confirm/);
  assert.doesNotMatch(await text('dialog'),/private DB/);
  await type('[name=notes]',' retry'); await click('#confirm');
  assert.equal(posts.at(-1).body.task_id,100);
  assert.equal(posts.at(-1).body.next_action_date,'2027-01-07');
  assert.match(await text('.hero'),/Elm Street Offices/);
  await click('.hero [data-act=open]'); await click(act('flag')); await click('#confirm');
  assert.deepEqual(posts.at(-1).body,{reason:'other',note:''});
  assert.match(await text('#notice'),/Already flagged/);
  await click('.hero [data-act=open]'); await checkWidth();
  await click(act('replies'));
  assert.match(await text('#replies'),/Thursday works/);
  assert.equal(await page.evaluate(()=>document.querySelectorAll('#replies img').length),0);
  await click(act('email')); await checkWidth();
  const value = sel=>page.evaluate(q=>document.querySelector(q).value,sel);
  await type('[name=subject]','Thursday');
  await type('[name=message]','Hello Alex, how about Thursday at four?');
  await type('#mail-ask textarea','advice');
  await click('#mail-ask button');
  await wait('#mail-ask button:enabled');
  assert.match(await text('#mail-thread'),/Keep the appointment/);
  assert.equal(await value('[name=message]'),'Hello Alex, how about Thursday at four?');
  await type('#mail-ask textarea','slow');
  await click('#mail-ask button');
  await page.evaluate(()=>{
    const el=document.querySelector('[name=message]');
    el.value+=' New edit';el.dispatchEvent(new Event('input',{bubbles:true}));
  });
  await wait('#mail-ask button:enabled');
  assert.match(await text('#mail-thread'),/draft changed/);
  assert.equal(await page.evaluate(()=>!!document.querySelector('#use-copy')),false);
  await click('.writing-hints button');
  await wait('#use-copy');
  assert.equal(posts.at(-1).body.history.length,4);
  assert.equal(posts.at(-1).body.subject,'Thursday');
  assert.match(posts.at(-1).body.message,/New edit/);
  await click('#use-copy');
  assert.equal(await value('[name=message]'),'Hello Alex, Thursday at 4?');
  await click('#undo-copy');
  assert.match(await value('[name=message]'),/New edit/);
  await click('#review-email');
  assert.match(await text('#final-copy'),/sam@example.test/);
  await click('#back-edit');
  await click('#confirm'); assert.match(posts.at(-1).url,/p1\/email\/save$/);
  assert.match(posts.at(-1).body.message,/New edit/);
  const afterSave = posts.length;
  await type('#prompt','Pull up the email for Elm Street Offices.');
  await click('#ask .primary');
  await checkWidth();
  assert.match(await text('dialog'),/Saved email draft/);
  assert.match(await value('[name=message]'),/Hello Alex/);
  assert.match(await text('dialog'),/Review required/);
  assert.equal(posts.length,afterSave);
  await click(act('new-email'));
  assert.equal(await value('[name=message]'),'');
  await click(act('close'));
  await click(act('outcome'));
  await type('[name=notes]','reassigned');
  await page.evaluate(()=>{
    document.querySelector('[name=outcome]').value='interested';
    document.querySelector('[name=next_action]').value='follow_up';
  });
  await click('#confirm');
  assert.match(await text('#notice'),/account or conversation changed/);
  assert.doesNotMatch(await text('main'),/Elm Street Offices|reassigned/);
  assert.equal(await page.evaluate(()=>document.querySelector('dialog').open),false);
  await resize(320,640); await checkWidth();
  assert.equal(await page.evaluate(()=>document.querySelector('.hero [data-act=dial]')),null);
  await click(act('queue'));
  await click('[data-id=p2]');
  assert.match(await text('main'),/Connect Google/);
  assert.equal(await page.evaluate(()=>document.querySelector('[data-act=dial]')),null);
  await click(act('email'));
  assert.match(await text('dialog'),/Granite Day School/i);
  assert.equal(await page.evaluate(()=>!!document.querySelector('#review-email')),false);
  await checkWidth();
  assert.equal(await value('[name=message]'),'');
  await click(act('close'));
  await checkWidth();
  await click(act('outcome')); await checkWidth(); await click(act('close'));
  await click(act('search')); await type('#query','Civic'); await click('[data-id=p4]');
  assert.equal(await page.evaluate(()=>document.querySelector('[data-act=dial]')),null);
  assert.equal(await page.evaluate(()=>document.querySelector('[data-act=email]')),null);
  deny(); await click(act('refresh'));
  assert.match(await text('main'),/session changed/);
  assert.doesNotMatch(await text('body'),/Northline|Civic/);
  assert.deepEqual(errors,[]);
  assert.ok(posts.every(p=>/^\/ao\/api\/(crm\/accounts\/p[01]\/(outcome|flag-for-jake|followup\/(draft|save))|workspace\/accounts\/p1\/(replies|email\/(assist|review|save))|max\/(ask|prospect-brief))$/.test(p.url)));
});
