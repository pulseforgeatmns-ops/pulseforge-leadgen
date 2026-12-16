'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const path=require('node:path');
const puppeteer=require('puppeteer');
const root=path.join(__dirname,'..');
const D=`sha256:${'a'.repeat(64)}`;
const ref=(type,id,version=1,role)=>({tenantId:'t1',missionId:'m1',artifactType:type,
  logicalId:id,physicalId:`${id}-${version}`,version,digest:D,...(role?{role}:{})});
function model({canApprove=false,contactDetail=false}={}){
  const d1=ref('paige.article_draft','article',1),d2=ref('paige.article_draft','article',2);
  const review=ref('atlas.seo_review','review');
  const article=(r,body)=>({ref:r,createdAt:'2026-12-11T00:00:00.000Z',owner:'Paige',title:'Guide',body,
    headings:[{level:1,text:'Guide'}],metadata:{title:'Guide',description:'Helpful'},
    internalLinks:[],editorialLimitations:[],completion:'complete',sourceRefs:[]});
  const publication={ref:ref('atlas.publication_package','package'),packageType:'publication',
    applicable:true,canDecide:canApprove,approvalReady:canApprove,canDecline:canApprove,
    approvalStatus:'awaiting_operator_approval',reviewContentPresent:true,
    title:'Guide',metadata:{title:'Guide',description:'Helpful'},siteId:'site',path:'/guide',
    canonicalUrl:'https://site.test/guide',internalLinkPlan:[],blockers:[],digest:D,
    bindings:[{...d2,role:'article'},{...review,role:'atlas_review'}],
    boundArticle:article(d2,'Full Paige article with a corrected typo.'),
    consequence:'Approve article for publishing handoff. This does not publish the article.'};
  return {mission:{tenantId:'t1',missionId:'m1',runtimeOwner:'amo',objective:'Grow organic demand',
    stage:'awaiting_operator_approval',lastDurableEventId:'event-1'},
    opportunities:[{ref:ref('atlas.organic_qualification','opp'),title:'Guide',category:'organic',
      decision:'qualified',priority:'high',evidenceReliability:'limited',siteOrPublication:'site',
      destination:'/guide',commercialRelevance:'Buyer fit',reasonCodes:['gap'],unknowns:[],
      missionStage:'awaiting_operator_approval',latestEvidenceAt:'2026-12-11T00:00:00.000Z',
      nextAction:'Await Max decision',evidence:[]}],
    groups:{briefs:[],drafts:[article(d1,'Full Paige article with a typo.'),
      article(d2,'Full Paige article with a corrected typo.')],reviews:[{ref:review,
        draftRef:d1,assessment:'clear',findings:[],limitations:[]}],dispositions:[],
      qualifications:[],contacts:[{ref:ref('scout.verified_contact','contact'),
        kind:'named_person',verification:'verified',verifiedAt:'2026-12-11T00:00:00.000Z',
        investigationCoverage:'complete',detailRestricted:!contactDetail,
        ...(contactDetail?{name:'Editor',role:'Editor',affiliation:'Pub',
          professionalRouteRef:'editor@pub.test',evidence:[]}:{})}],pitches:[],contributions:[],
      assessments:[],verifications:[{ref:ref('atlas.organic_page_verification','verify'),
        kind:'organic',observedAt:'2026-12-11T00:00:00.000Z',
        reportedClaimRef:ref('max.external_result_claim','claim'),requestedUrl:'https://site.test/guide',
        resolvedUrl:'https://site.test/guide',canonical:'https://site.test/guide',checks:{indexing:{
          verdict:'unknown',checkProvenance:'not_checked'}},contradictions:[]}],
      visibility:[],outcomes:[{ref:ref('rex.outcome_observation','outcome'),kind:'organic',
        period:{end:'2026-12-11T00:00:00.000Z'},sessions:{state:'unknown',reason:'No source',unit:'count'},
        qualifiedActivity:{state:'unknown',reason:'No source',unit:'count'},
        conversions:[],commercialOutcomes:[],limitations:[]}],learnings:[],audits:[]},
    packages:[publication],history:[{eventId:'event-1',at:'2026-12-11T00:00:00.000Z',
      actor:'max',kind:'delegation_created',reason:'Recorded mission event',relatedRefs:[d1]}]};
}
async function browser(){return puppeteer.launch({executablePath:process.env.CHROMIUM_PATH||'/usr/bin/chromium',headless:true,
  args:['--no-sandbox','--disable-dev-shm-usage']});}
async function mount(page,data){await page.setContent('<!doctype html><html lang="en"><body><section class="panel" id="workspacePanel"></section></body></html>');
  await page.addStyleTag({path:path.join(root,'public/shared/atlas-mission-panel.css')});
  await page.addScriptTag({path:path.join(root,'public/shared/atlas-mission-panel.js')});
  await page.evaluate(async(m)=>{window.decisions=[];window.confirm=()=>true;
    window.effects={provider:0,publisher:0,queue:0,send:0,spend:0};
    window.fetch=()=>{window.effects.provider++;throw Error('denied external I/O');};
    const view=window.AtlasMissionPanel.mount(document.querySelector('#workspacePanel'),{
      load:async()=>m,onDecision:async(d)=>{window.decisions.push(d);return {ref:{...d.packageRef,artifactType:'max.approval_decision'},
      packageRef:d.packageRef,decision:d.decision,execution:'unverified'};}});
    await view.ready;},data);}
test('keyboard and narrow-screen mission review preserves status language and focus',async()=>{
  const b=await browser();try{const page=await b.newPage();await page.setViewport({width:390,height:844});
    await mount(page,model());
    const summary=await page.$('summary');await summary.focus();await page.keyboard.press('Enter');
    await page.waitForFunction(()=>document.activeElement?.tagName==='H3');
    const focus=await page.evaluate(()=>document.activeElement?.textContent);
    assert.equal(focus,'Guide');
    await page.evaluate(()=>document.querySelectorAll('details').forEach(el=>el.open=true));
    const text=await page.evaluate(()=>document.body.innerText);
    assert.match(text,/Grow organic demand/);assert.match(text,/Evidence reliability/);
    assert.match(text,/unknown · No source/i);
    assert.doesNotMatch(await page.content(),/editor@pub\.test/);
    for(const button of await page.$$('button'))if(await button.evaluate(el=>el.textContent)==='Show current'){
      await button.click();break;}
    assert.match(await page.evaluate(()=>document.body.innerText),/Current · v2/);
    const overflow=await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth);
    assert.equal(overflow,false);
    const compare=await page.$('button');assert(compare);
  }finally{await b.close();}});
test('untrusted article text renders as text, never executable markup',async()=>{
  const b=await browser();try{const page=await b.newPage();const m=model();
    m.groups.drafts[0].body='<img src=x onerror="window.injected=true">';
    await mount(page,m);await page.evaluate(()=>document.querySelectorAll('details').forEach(x=>x.open=true));
    assert.equal(await page.evaluate(()=>document.querySelectorAll('article img').length),0);
    assert.equal(await page.evaluate(()=>window.injected||false),false);
  }finally{await b.close();}});
test('finding navigation opens and focuses the exact reviewed draft passage',async()=>{
  const b=await browser();try{const page=await b.newPage();const m=model();
    m.groups.reviews[0].findings=[{id:'f1',severity:'advisory',component:'heading',
      passageAnchor:'heading-0',reason:'Check heading',remedy:'Review wording',evidence:[]}];
    await mount(page,m);for(const summary of await page.$$('summary')){
      if((await summary.evaluate(el=>el.textContent)).startsWith('Atlas SEO review')){await summary.click();break;}}
    const jump=await page.$('button[aria-label="Go to passage heading-0 in reviewed draft v1"]');
    await jump.click();
    const result=await page.evaluate(()=>({text:document.activeElement?.textContent,
      draft:document.activeElement?.closest('[data-draft-id]')?.getAttribute('data-draft-id'),
      open:document.activeElement?.closest('details')?.open}));
    assert.deepEqual(result,{text:'Guide',draft:'article-1',open:true});
  }finally{await b.close();}});
test('safe failure announces no decision and exposes no raw exception',async()=>{
  const b=await browser();try{const page=await b.newPage();
    await page.setContent('<section id="workspacePanel"></section>');
    await page.addScriptTag({path:path.join(root,'public/shared/atlas-mission-panel.js')});
    const result=await page.evaluate(async()=>{try{await window.AtlasMissionPanel.mount(
      document.querySelector('#workspacePanel'),{load:async()=>{throw Error('secret contact route');},
        onDecision:async()=>{throw Error('must not run');}}).ready;}catch{}
      return document.body.innerText;});
    assert.match(result,/Atlas review unavailable/);assert.doesNotMatch(result,/secret contact route/);
  }finally{await b.close();}});
test('sequential version review and approval-only confirmation have no external action',async()=>{
  const b=await browser();try{const page=await b.newPage();
    let requests=0;await page.setRequestInterception(true);
    page.on('request',r=>{requests++;r.abort();});
    await mount(page,model({canApprove:true}));
    const buttons=await page.$$('button');for(const button of buttons){const text=await button.evaluate(el=>el.textContent);
      if(text==='Show current'){await button.click();break;}}
    assert.match(await page.evaluate(()=>document.body.innerText),/Current · v2/);
    for(const summary of await page.$$('summary')){const text=await summary.evaluate(el=>el.textContent);
      if(text.startsWith('publication package')){await summary.click();break;}}
    const approval=await page.$$('button');for(const button of approval){const text=await button.evaluate(el=>el.textContent);
      if(text.startsWith('Approve article for publishing handoff')){await button.click();break;}}
    assert.equal(await page.evaluate(()=>window.decisions.length),1);
    assert.match(await page.evaluate(()=>document.body.innerText),/No publication or outreach has occurred/);
    assert.equal((await page.evaluate(()=>window.decisions[0])).expectedDigest,D);
    assert.deepEqual(await page.evaluate(()=>window.effects),
      {provider:0,publisher:0,queue:0,send:0,spend:0});assert.equal(requests,0);
  }finally{await b.close();}});

test('embedded mission preserves Max context, handles late reads and clears on tenant change',async()=>{
 const b=await browser();
 try{
 const page=await b.newPage();
 await page.setContent('<section id="workspacePanel" data-component="missionWorkspace"><h2>Max objective</h2></section>');
 await page.addScriptTag({path:path.join(root,'public/shared/atlas-mission-panel.js')});
 const result=await page.evaluate(async data=>{
  const host=document.querySelector('#workspacePanel');
  let finish,closed=0;
  const attach=(missionId,load)=>AtlasMissionPanel.attach(host,{tenantId:'t1',missionId,load,onClose:()=>closed++});
  const first=attach('m1',()=>new Promise(resolve=>{finish=resolve;}));
  await Promise.resolve();
  const second=attach('m2',async()=>JSON.parse(JSON.stringify(data).replaceAll('m1','m2').replace('Grow organic demand','Second mission')));
  await second.ready;
  finish(data);await first.ready.catch(()=>{});
  const text=host.innerText;
  document.dispatchEvent(new CustomEvent('pulseforge:tenant-changed'));
  const cleared=host.innerText;
  const mismatch=attach('m2',async()=>data);
  await mismatch.ready.catch(()=>{});
  return {text,cleared,closed,mismatch:host.innerText};
 },model());
 assert.match(result.text,/Second mission/);
 assert.doesNotMatch(result.text,/Grow organic demand/);
 assert.equal(result.closed,2);
 assert.equal(result.cleared.trim(),'Max objective');
 assert.match(result.mismatch,/unavailable/);
 assert.doesNotMatch(result.mismatch,/Grow organic demand/);
 }finally{await b.close();}
});
test('cancel and unconfirmed decision never display success or allow blind retry',async()=>{
 const b=await browser();
 try{
 const page=await b.newPage();
 await page.setContent('<section id="workspacePanel" data-component="missionWorkspace"></section>');
 await page.addScriptTag({path:path.join(root,'public/shared/atlas-mission-panel.js')});
 const result=await page.evaluate(async data=>{
 const host=document.querySelector('#workspacePanel');
 let calls=0;
 await AtlasMissionPanel.attach(host,{...data.mission,load:async()=>data,onDecision:async()=>{calls++;return {ok:true};}}).ready;
 const button=[...host.querySelectorAll('button')].find(x=>x.textContent.startsWith('Approve article'));
 window.confirm=()=>false;button.click();const cancelled=calls;
 window.confirm=()=>true;button.click();await new Promise(r=>setTimeout(r,0));
 return {cancelled,calls,disabled:button.disabled,text:host.querySelector('[role=status]').textContent};
 },model({canApprove:true}));
 assert.deepEqual([result.cancelled,result.calls,result.disabled],[0,1,true]);
 assert.match(result.text,/outcome unconfirmed/);
 assert.doesNotMatch(result.text,/Approved/);
 }finally{await b.close();}
});
test('exact review dispositions, evidence and invalidated package remain distinct on narrow screens',async()=>{
 const b=await browser();
 try{
 const page=await b.newPage();await page.setViewport({width:320,height:760});
 const m=model();const r=m.groups.reviews[0];
 r.findings=[{id:'F',severity:'blocking',reason:'Unsupported claim',remedy:'Verify it',component:'title',evidence:[]}];
 m.groups.dispositions=[{reviewRef:ref('atlas.seo_review','unrelated'),items:[{findingId:'F',reviewedDraftRef:r.draftRef,rationale:'wrong draft'}]},
 {reviewRef:r.ref,items:[{findingId:'F',reviewedDraftRef:r.draftRef,decision:'declined',rationale:'Requires evidence',decidedAt:'2026-12-11'}]}];
 m.packages[0].approvalStatus='invalidated';m.packages[0].blockers=['Blocking finding remains'];
 m.opportunities[0].evidence=['observed','inferred','unknown'].map(classification=>({claim:'Claim',classification,
 source:'fixture://page',observedAt:'2026-12-10',artifactRef:m.opportunities[0].ref}));
 m.groups.opportunities=m.opportunities;
 await mount(page,m);await page.evaluate(()=>document.querySelectorAll('details').forEach(x=>x.open=true));
 const text=await page.evaluate(()=>document.body.innerText);
 for(const value of ['observed','inferred','unknown','fixture://page','2026-12-10','Requires evidence','blocking','invalidated','Blocking finding remains'])assert(text.includes(value),value);
 assert.doesNotMatch(text,/wrong draft/);
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth),false);
 }finally{await b.close();}
});
