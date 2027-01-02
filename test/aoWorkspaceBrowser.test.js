'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const { AO_CRM_OUTCOMES, AO_CRM_NEXT_ACTIONS } = require('../utils/aoCrmTypes');
const { AO_ACCOUNT_FLAG_REASONS } = require('../utils/aoAccountFlagTypes');

const tony = {
  from: 'tony@goanchorcleaning.com', to: 'alex@northline.example',
  subject: 'Thursday at Northline Dental',
  original: 'Hi Alex,\n\nThanks for taking my call. I wanted to see if Thursday at 4 still works for me to stop by and walk through the office with you. We can start with the waiting room and front desk.\n\nThanks,\nTony',
  shorter: 'Hi Alex,\n\nDoes Thursday at 4 still work for a walkthrough? We can start with the waiting room and front desk.\n\nThanks,\nTony',
  reply: 'Thursday at 4 works for me. Come in through the main entrance and I’ll meet you at the front desk.',
};

function fixture({ walkthrough = false, empty = false } = {}) {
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
  let denied = false, connected = false, sent = false;
  if (walkthrough) {
    data.name = 'Tony';
    data.greeting = 'Good morning, Tony.';
    data.accounts[0].action = 'Confirm walkthrough';
  }
  if (empty) Object.assign(data,{accounts:[],queue:[],conversations:[]});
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
    if (url === '/ao/api/workspace') return json(walkthrough
      ? {...data,mailbox:{address:tony.from,connected}} : data);
    if (req.headers['x-ao-workspace'] !== data.scope) return res.writeHead(403).end();
    let buf = '';
    for await (const part of req) buf += part;
    const body = buf ? JSON.parse(buf) : {};
    if (req.method === 'POST') posts.push({ url,body });
    if (url === '/ao/api/workspace/phone-handoff') {
      delete data.phoneHandoff;
      return res.writeHead(409).end('{"code":"HANDOFF_UNAVAILABLE"}');
    }
    const id = url.split('/')[5];
    if (empty && url.endsWith('/mailbox/connect')) return json({url:'https://example.invalid'});
    if (empty && url.endsWith('/mailbox/verify')) return json({verified:connected});
    if (walkthrough && id === 'p0') {
      if (url === '/ao/api/crm/accounts/p0') return json({
        prospect_id:id, emailReviewEnabled:connected, mailbox:{address:tony.from, connected},
        summary:{assigned_ao_id:24, address:'Manchester, NH',
          why_account_matters:'Northline is reviewing its evening cleaning contract this month.',
          recommended_angle:'Confirm when the last patient leaves and which rooms the team should see first.'},
        contact:{name:'Alex Taylor',role:'Office Manager',phone:'6035550146',email:tony.to},
        sales_state:{current_status:'contacted',next_action:'Confirm Thursday’s walkthrough'},
        history:[{activity_type:'phone_call',created_at:'2027-01-04',notes:'Alex asked for a walkthrough after the last patient leaves.'}],
      });
      if (url.endsWith('/email/assist')) return json({
        reply:'I’d lead with the time and keep the two areas you discussed.', suggestion:{message:tony.shorter},
      });
      if (url.endsWith('/email/review')) return json({allowed:connected,token:'sample',from:tony.from,to:tony.to});
      if (url.endsWith('/email/send')) {
        sent = connected && !sent && body.confirm === true && body.token === 'sample' && body.to === tony.to;
        return json({sent});
      }
      if (url.endsWith('/replies')) return json({replies:sent ?
        [{subject:'Re: '+tony.subject,message:tony.reply,receivedAt:'2027-01-05T14:00:00Z'}] : []});
    }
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
  return { server, posts, connect:()=>{connected=true;}, deny:()=>{denied=true;},
    offerPhone:()=>{data.phoneHandoff={name:'Test Offices',token:'sample-only'};} };
}

test('one-time dialer card requires confirmation and retires a stale approval without dialing', {
  timeout:60000, skip:process.env.AO_WORKSPACE_BROWSER_TEST !== '1',
}, async t=>{
  const {server,posts,offerPhone}=fixture({empty:true});
  offerPhone();
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(()=>server.close());
  const browser=await require('./helpers/puppeteerTestBrowser').launchTestBrowser(require('puppeteer'));
  t.after(()=>browser.close());
  const page=await browser.newPage();
  await page.setViewport({width:390,height:844});
  await page.goto('http://127.0.0.1:'+server.address().port+'/ao/workspace');
  const once='[data-act="dial-once"]';
  await page.waitForSelector(once);
  assert.equal(await page.$('#phone-handoff [data-act=email], a[href^="tel:"]'),null);
  page.once('dialog',d=>d.dismiss());
  await page.click(once);
  await page.waitForSelector('#app:not([aria-busy])');
  assert.equal(posts.length,0);
  page.once('dialog',d=>d.accept());
  await page.click(once);
  await page.waitForFunction(()=>document.querySelector('#notice').textContent.includes('Refresh'));
  assert.equal(await page.$(once),null);
  assert.deepEqual(posts,[{url:'/ao/api/workspace/phone-handoff',body:{token:'sample-only',confirm:true}}]);
  await page.reload();
  await page.waitForSelector('.hero');
  assert.equal(await page.$(once),null);
});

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

test('Tony can review his own copy, collaborate with Max and confirm once (synthetic only)', {
  timeout:90000, skip:process.env.AO_WORKSPACE_BROWSER_TEST !== '1',
}, async t=>{
  const {server, posts, connect} = fixture({walkthrough:true});
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(()=>server.close());
  const base = 'http://127.0.0.1:'+server.address().port;
  const browser = await require('./helpers/puppeteerTestBrowser').launchTestBrowser(require('puppeteer'));
  t.after(()=>browser.close());
  const page = await browser.newPage();
  const errors = [];
  page.on('pageerror',err=>errors.push(err.message));
  await page.setRequestInterception(true);
  page.on('request',req=>{
    if (req.url().startsWith(base+'/')) return req.continue();
    errors.push('Unexpected external request');
    return req.abort();
  });
  page.setDefaultTimeout(10000);
  const ready = ()=>page.waitForSelector('#app:not([aria-busy])');
  async function click(selector) {
    await page.waitForSelector(selector,{visible:true});
    await page.click(selector);
    await ready();
  }
  const value = ()=>page.$eval('[name=message]',el=>el.value);
  const text = selector=>page.$eval(selector,el=>el.innerText);
  const sends = ()=>posts.filter(p=>p.url.endsWith('/email/send'));
  async function capture(name) {
    const dir = process.env.AO_WORKSPACE_QA_DIR;
    if (!dir) return;
    fs.mkdirSync(dir,{recursive:true});
    await page.mouse.move(0,0);
    await page.screenshot({path:path.join(dir,'Tony-'+name+'.png')});
  }
  await page.setViewport({width:1440,height:960});
  await page.goto(base+'/ao/workspace');
  await page.waitForSelector('.hero');
  await ready();
  assert.match(await text('main'),/Good morning, Tony/);
  await capture('Today');
  await page.setViewport({width:390,height:844});
  await capture('Phone');
  await page.setViewport({width:1440,height:960});
  await click('.hero [data-act=open]');
  assert.match(await text('main'),/Connect Google/);
  await capture('Connect');
  await click('[data-act=email]');
  assert.match(await text('#email-policy'),/Draft only/);
  assert.equal(await page.$('#review-email'),null);
  await click('[data-act=close]');
  await click('[data-act=home]');
  connect(); // Only change the in-memory fixture. No live sign-in.
  await page.type('#prompt','Max, open the email for Northline Dental.');
  await click('#ask .primary');
  await page.waitForSelector('#review-email');
  assert.equal(posts.length,0);
  assert.match(await text('#letter'),/alex@northline\.example/);
  assert.ok(await page.evaluate(()=>document.querySelector('#edit').getBoundingClientRect().right <=
    document.querySelector('#partner').getBoundingClientRect().left + 1));
  await page.type('[name=subject]',tony.subject);
  await page.type('[name=message]',tony.original);
  await click('#review-email');
  assert.equal(posts.length,1);
  assert.equal(posts[0].body.message,tony.original);
  assert.match(posts[0].url,/\/email\/review$/);
  await click('#back-edit');
  await page.type('#mail-ask textarea','Can we make it shorter and keep Thursday at 4?');
  await click('#mail-ask button');
  await page.waitForSelector('#use-copy');
  assert.equal(await value(),tony.original);
  await capture('Max');
  await click('#use-copy');
  assert.equal(await value(),tony.shorter);
  await click('#undo-copy');
  assert.equal(await value(),tony.original);
  await click('.writing-hints button');
  await click('#use-copy');
  await click('#review-email');
  const review = await text('#final-copy');
  for (const part of [tony.from,tony.to,tony.subject,'Does Thursday at 4 still work','Confirm send']) {
    assert.ok(review.includes(part),part);
  }
  assert.equal(sends().length,0);
  await capture('Review');
  await click('#send-email');
  assert.equal(sends().length,1);
  assert.deepEqual(sends()[0],{url:'/ao/api/workspace/accounts/p0/email/send',
    body:{subject:tony.subject,message:tony.shorter,to:tony.to,token:'sample',confirm:true}});
  assert.match(await text('#notice'),/Email sent/);
  await click('.hero [data-act=open]');
  assert.equal(await text('#replies'),'');
  await click('[data-act=replies]');
  assert.ok((await text('#replies')).includes(tony.reply));
  await capture('Reply');
  assert.equal(sends().length,1);
  assert.deepEqual(errors,[]);
});

test('Tony can reach Google setup and verify access with zero eligible prospects', {
  timeout:60000,skip:process.env.AO_WORKSPACE_BROWSER_TEST!=='1',
},async t=>{
  const {server,posts,connect}=fixture({walkthrough:true,empty:true});
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(()=>server.close());
  const base='http://127.0.0.1:'+server.address().port;
  const browser=await require('./helpers/puppeteerTestBrowser').launchTestBrowser(require('puppeteer'));
  t.after(()=>browser.close());
  const page=await browser.newPage();
  const errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  await page.setRequestInterception(true);
  page.on('request',req=>{
    if(req.url().startsWith(base+'/')) return req.continue();
    errors.push('Unexpected external request');
    return req.abort();
  });
  page.setDefaultTimeout(8000);
  await page.goto(base+'/ao/workspace');
  await page.waitForSelector('.setup-mail [data-act=connect-mail]');
  assert.equal(await page.$('[data-act=email]'),null);
  for(const [width,height] of [[1440,960],[1024,768],[390,844],[320,640]]){
    await page.setViewport({width,height});
    assert.ok(await page.evaluate(()=>{
      const card=document.querySelector('.setup-mail');
      const btn=card.querySelector('button').getBoundingClientRect();
      return card.scrollWidth<=card.clientWidth+1 && btn.left>=0 && btn.right<=innerWidth &&
        btn.bottom<=document.querySelector('#dock').getBoundingClientRect().top;
    }), 'setup button visible and fits at '+width);
    if(process.env.AO_WORKSPACE_QA_DIR && [390,1440].includes(width)){
      fs.mkdirSync(process.env.AO_WORKSPACE_QA_DIR,{recursive:true});
      await page.screenshot({path:path.join(process.env.AO_WORKSPACE_QA_DIR,'Tony-Setup-'+width+'.png')});
    }
  }
  assert.equal(posts.length,0);
  await page.click('[data-act=connect-mail]');
  await page.waitForFunction(()=>document.querySelector('#notice').innerText.includes('Couldn’t start'));
  assert.deepEqual(posts,[{url:'/ao/api/workspace/mailbox/connect',body:{}}]);
  connect();
  await page.reload();
  await page.waitForSelector('[data-act=verify-mail]');
  await page.click('[data-act=verify-mail]');
  await page.waitForFunction(()=>document.querySelector('#notice').innerText.includes('No email was sent'));
  assert.deepEqual(posts.slice(1),[{url:'/ao/api/workspace/mailbox/verify',body:{}}]);
  assert.deepEqual(errors,[]);
});
