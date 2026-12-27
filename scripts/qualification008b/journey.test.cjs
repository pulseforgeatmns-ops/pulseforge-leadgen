'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const path=require('node:path');
const fs=require('node:fs');
const {fixture,target}=require(process.env.PF_Y_FIXTURE);
const {history}=target('./scripts/qualification007z/probe.cjs');
const {login,core,change,ready,detect}=require(path.join(path.dirname(process.env.PF_Y_FIXTURE),'helpers.cjs'));
const {A,B,seed,truth}=require('./business.cjs');
const out=process.env.PF_007S_EVIDENCE;
const lane=process.env.PF_008B;
const width=Number(lane.split('-')[1]),height=({1440:900,1180:820,900:700})[width];
const deck='/api/v1/command-deck', opened='/api/v1/max/workspace/open', asked='/api/v1/max/workspace/ask';
const traceWrites=(trace,table)=>trace.filter(q=>q.targets?.[0]===table).reduce((n,q)=>n+(q.affected||0),0);
const equal=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
const first='1:prospect:20000000-0000-4000-8000-000000000001',second=first.slice(0,-1)+'2';
const objective='1:strategic_objective:30000000-0000-4000-8000-000000000001';
const company='1:company:10000000-0000-4000-8000-000000000001';
const details='[data-panel-id=details]',inv='[data-panel-id=investigation]';
const pin=id=>'[aria-label="Pin '+id+' to this record"]';
const select=id=>'#lwBusinessOrbit [data-object-id="'+id+'"]';
const summary='Summarize the selected record.', approvals='Do we have anything pending for approval?';
test('008B operator '+lane,async t=>{
 const f=await fixture(t);
 const errors=[],blocked=[],issues=[],actions=[],phases=[],shots=[],answers=[],states=[],writes=[],models=[],late=[],proof=[];
 const report={lane,width,height,errors,blocked,issues,actions,phases,shots,answers,states,writes,models,late,proof};
 const save=()=>f.save('operator',report);
 const check=(name,value,detail)=>{proof.push([name,!!value]); if(!value){issues.push({name,detail}); console.log('FAIL',name,detail)} save()};
 let mark=performance.now(),index=0,phase='setup';
 const step=name=>{phases.push({phase,ms:Math.round(performance.now()-mark),interactions:actions.length-index});index=actions.length;mark=performance.now();phase=name;console.log(name);save()};
 report.ownerReceipt=require('node:crypto').createHash('sha256').update(JSON.parse(fs.readFileSync(path.join(out,'owner-preparation.jsonl'),'utf8').trim().split('\n').at(-1)).receiptRunId).digest('hex');
 await seed(f.db);
 let fp,seq,offset=0;
 async function snap(label,allow=[]){
   const current=await f.snapshot(label,fp);
   const sequences=(await f.db.query("SELECT sequencename,last_value FROM pg_sequences WHERE schemaname='public' ORDER BY 1")).rows;
   const trace=f.readTrace(), rows=trace.slice(offset).filter(q=>['INSERT','UPDATE','DELETE','MERGE','COPY'].includes(q.command)&&q.affected);
   const delta=Object.keys(current).filter(k=>!equal(fp?.[k],current[k]));
   const moved=sequences.filter((v,i)=>!equal(seq?.[i],v)).map(v=>v.sequencename);
   const effects={};
   for (const q of rows){const key=[q.route,q.command,q.targets[0]].join(' ');effects[key]=(effects[key]||0)+q.affected}
   writes.push({label,changes:fp?delta:[],sequences:seq?moved:[],effects,offset:trace.length});
   if(fp){
     check(label+' physical',delta.every(k=>allow.includes(k)),delta);
     check(label+' sequences',moved.every(k=>allow.some(name=>k.startsWith(name+'_'))),moved);
     check(label+' writes',rows.every(q=>q.targets[0]==='session'||allow.includes(q.targets[0])),effects);
   }
   check(label+' outbound',Object.entries(current).every(([k,v])=>!/outbound|email_events|provider_events|touchpoints/.test(k)||v.rows===0));
   fp=current;seq=sequences;offset=trace.length;
 }
 const contexts=['operator_contexts','operator_context_rebuild_events'],init=['discovery_profiles','command_deck_domain_priority'];
 await snap('seeded');
 await f.start();await f.verify('startup');
 await snap('startup',['clients','users']);
 const b=await target('puppeteer').launch({executablePath:process.env.CHROMIUM_PATH,headless:true,
    args:['--no-sandbox','--disable-dev-shm-usage','--disable-background-networking','--disable-component-update',
      '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1']});
 const page=await b.newPage();
 let closed=false;
 t.after(async()=>{
   if(!closed){
     try{await page.screenshot({path:path.join(out,'interrupted.jpg')})}catch(e){report.captureError=e.name}
     await b.close();
   }
   report.browserExited=b.process().exitCode!==null||b.process().signalCode!==null;
   save();
 });
 await page.setViewport({width,height});
 await page.emulateMediaFeatures([{name:'prefers-reduced-motion',value:'reduce'}]);
 await page.evaluateOnNewDocument(()=>{
   window.bReceipts=[];
   document.addEventListener('pulseforge:workspace-navigation-rendered',e=>window.bReceipts.push(e.detail));
 });
 const frame=()=>page.evaluate(()=>new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(()=>r()))));
 const click=async s=>{actions.push(s);await page.click(s);await frame()};
 const key=async(s,k='Enter')=>{actions.push(s+' '+k);await page.focus(s);await page.keyboard.press(k);await frame()};
 const text=s=>page.$eval(s,n=>n.innerText);
 const visible=s=>page.evaluate(s=>{const n=document.querySelector(s);if(!n)return false;const r=n.getBoundingClientRect();return n.checkVisibility({checkOpacity:true,checkVisibilityCSS:true})&&r.width>0&&r.height>0&&r.x<innerWidth&&r.y<innerHeight&&r.bottom>0&&r.right>0},s);
 const selection=()=>page.evaluate(()=>window.SpatialDeck.getCanonicalSelectionContext());
 const receipts=()=>page.evaluate(()=>window.bReceipts);
 const sid=()=>page.evaluate(()=>window.PulseforgeMaxWorkspaceSession.currentId());
 const thread=()=>page.$eval('#mxThread',n=>n.textContent);
 const close=async()=>{if(await visible('#maxWorkspace'))await click('[aria-label="Close Max"]')};
 // Distinguish DOM identity from text exposed within all clipping ancestors.
 const geometry=async()=>page.evaluate(()=>{
   const box=sel=>{
     const n=document.querySelector(sel),r=n.getBoundingClientRect(),style=getComputedStyle(n);
     const top=document.elementFromPoint(r.x+r.width/2,r.y+r.height/2);
     return {height:r.height,width:r.width,display:style.display,overflow:style.overflow,
       front:n.contains(top),hitPanel:top?.closest('[data-panel-id]')?.dataset.panelId};
   };
   return {layer:box('#cdCanonicalLayer'),area:box('.work-area'),
     details:box('[data-panel-id=details]'),body:box('[data-panel-id=details] .panel-body'),
     title:box('.lw-detail h3'),titleText:document.querySelector('.lw-detail h3').innerText};
 });
 const shot=async name=>{
   await frame();
   const layout=await page.evaluate(()=>[...document.querySelectorAll('.context-core,.domain-node,.object-node,.panel,.grip,.resize,#maxWorkspace,.lc-brief,.lw-company-link,.lw-workspace-controls,#cdWorkspaceLock,.mx-close')].filter(n=>n.checkVisibility({checkVisibilityCSS:true})).map(n=>{
     const r=n.getBoundingClientRect(),p=document.elementFromPoint(r.x+r.width/2,r.y+r.height/2);
     return [n.dataset.panelId||n.dataset.objectId||n.dataset.domainId||n.id||n.className,...[r.x,r.y,r.width,r.height].map(Math.round),n.contains(p),n.scrollWidth-n.clientWidth,n.scrollHeight-n.clientHeight];
   }));
   shots.push({name,layout});
   await page.screenshot({path:path.join(out,name+'.jpg'),type:'jpeg',quality:86});save();
 };
 const state=async name=>{
   const data=await page.evaluate(()=>{
     const c=window.SpatialDeck.getCanonicalSelectionContext();
     const k='pulseforge.commandDeck.presentation.v1:73:'+c.tenantId+':one-canvas';
     return {tenant:c.tenantId,mode:c.mode,selected:c.selectedId,locked:c.layoutLocked,panels:c.panels,
       layout:JSON.parse(localStorage.getItem(k+':field.v1'))?.panels,thread:document.querySelector('#mxThread').textContent.length,
       core:document.querySelector('.context-core')?.innerText,focus:document.activeElement.className};
   });
   const session=await sid();
   data.session=session?sessionLabel(session):null;
   states.push({name,...data});save();return data;
 };
 const sessions=[];
 function sessionLabel(id){if(!sessions.includes(id))sessions.push(id);return sessions.indexOf(id)+1}
 const truthFor=(id,missing=false)=>truth(f.db,id,missing);
 async function model(response,id,name,missing=false){
   const m=await (await response).json(), sql=await truthFor(id,missing);
   const d=m.spatialOverview.domains.find(d=>d.id==='content');
   const view=m.livingWorkspace,records=view.objects.map(x=>[x.id,x.title,x.state]);
   const observed={name,sql,tenant:view.tenantId,records,recs:d.drawer.recommendations.map(x=>x.title).sort(),
     approvals:m.livingBrief.approvals,priorities:m.spatialOverview.domains.map(x=>[x.id,x.priority,x.summary.compressed])};
   await frame();
   observed.cached=await page.evaluate(()=>{
     const m=JSON.parse(sessionStorage.getItem('pulseforge.commandDeck.lastSuccessful'))?.model;
     return {tenant:m?.livingWorkspace?.tenantId,brief:m?.livingBrief?.clientId,
       pending:m?.livingBrief?.approvals?.pending??null,companies:Object.hasOwn(m?.livingWorkspace||{},'relatedCompanies'),
       records:m?.livingWorkspace?.objects.map(x=>x.id)};
   });
   check(name+' scoped cache',observed.cached.tenant===String(id)&&String(observed.cached.brief)===String(id)&&
     observed.cached.pending===(missing?null:sql.pending)&&!observed.cached.companies&&
     equal(observed.cached.records,records.map(x=>x[0])),observed.cached);
   observed.content=await page.$eval('#lwBusinessOrbit [data-domain-id="content"] .node-note',n=>n.textContent);
   check(name+' field summary',observed.content===d.summary.compressed,observed.content);
   models.push(observed);
   check(name+' scope',view.tenantId===String(id)&&view.objects.every(x=>x.tenantId===String(id)));
   check(name+' source records',[sql.objective,sql.mission,...sql.prospects.map(p=>p[1]+' '+p[2])].every(v=>records.some(x=>x[1]===v)),records);
   check(name+' recommendations',equal(sql.recs,observed.recs),observed.recs);
   check(name+' approvals',missing?observed.approvals===null:observed.approvals?.pending===sql.pending);
   return m;
 }
 const brief=async(name,n)=>{
   await key('.lw-workspace-controls > button:last-child');
   await page.waitForSelector('.lc-brief',{visible:true});
   const lines=await text('#lcBriefLines');
   const sql=await truthFor(Number((await selection()).tenantId),n===null);
   check(name+' pipeline',lines.includes(sql.prospects.length+' open')&&lines.includes(sql.prospects.filter(r=>r[3]==='warm').length+' warm')&&lines.includes('Google Ads data is unavailable'),lines);
   report[name]=lines;
   check(name+' pending',n===null?/temporarily unavailable/i.test(lines):lines.includes(n+' pending'),lines);
   await shot(name);await key('.lw-close-brief');
 };
 async function open(id,label){
   const res=detect(page,opened);
   await click('#cdSpatialMax');const data=await (await res).json();
   await ready(page);await frame();
   const sql=await truthFor(id);
   const status=data.context.tenantWorkspace;
   report[label]={text:await text('#mxThread'),workspace:status,summary:data.opening?.fullText,brief:data.sessionBrief?.contextVersion};
   check(label+' Max opening',status.clientIntelligence.approved===true&&status.prospects.count===sql.prospects.length&&status.missions.count===sql.engine&&data.sessionId&&data.context.tenantId===String(id)&&status.knowledge.count===sql.knowledge&&status.campaigns.count===sql.campaigns&&status.outcomes.count===null&&data.operatorContext?.version===1,report[label]);
   // OpeningStateBuilder gives an existing spatial selection precedence.
   const current=(await selection()).selectedId;
   if(current){
     const prospect=sql.prospects.find(row=>id+':prospect:'+row[0]===current);
     check(label+' selected greeting',current===first&&report[label].brief===1&&
       report[label].text.includes(prospect[1]+' '+prospect[2])&&report[label].text.includes('prospect_workspace')&&
       report[label].text.includes('follow_up')&&report[label].text.includes('Missing information: company'));
   }else check(label+' objective in Max',report[label].text.includes(sql.objective)&&report[label].brief===1);
   return data.sessionId;
 }
 step('A');
 const arrival=detect(page,deck);
 actions.push('login email','login password','submit');
 await login(page,f.origin,false,errors,blocked);
 await model(arrival,1,'arrival');
 const entry=await state('arrival');
 check('automatic field',!entry.selected&&entry.core.includes(A.name)&&await visible('#lwBusinessCanvas'),entry);
 await shot('01-field');
 await snap('login and first load',['users',...init]);
 await brief('02-brief',2);
 let conversation=await open(1,'morning');
 check('brief evidence',report.morning.summary.includes(A.objective)&&report.morning.text.includes(A.objective)&&report['02-brief'].includes('2 warm')&&report['02-brief'].includes('Google Ads data is unavailable'));
 await shot('03-max');await close();
 await snap('first Max',contexts);
 step('B');
 await click('[data-lens=objectives]');await click('[data-objective-id="'+objective+'"] .objective-open');
 check('objective', (await selection()).selectedId===objective&&(await text(details)).includes(A.objective)&&(await text(inv)).includes('operator_objectives'),await text(details));
 await shot('04-objective');
 await click('[data-lens=operations]');await click('#lwBusinessOrbit [data-domain-id=acquisition]');
 await click(select(first));await shot('05-prospect');
 check('selected prospect',(await selection()).selectedId===first&&(await text(details)).includes('Robin Pine'));
 await click('.lw-company-link');
 check('company',(await text('.lw-company-detail')).includes(A.company)&&(await selection()).selectedId===first);
 await shot('06-company');
 await click('.lw-company-back');await click(pin('details'));await click(select(second));await click(pin('investigation'));
 await click(select(first));
 const pins=await state('both pinned');
 check('independent pins',pins.panels.every(p=>p.pinned&&p.recordId===(p.id==='details'?first:second)));
 await shot('07-pins');
 await snap('panels');
 step('C');
 async function submit(question){
   if(!await visible('#maxWorkspace'))await click('#cdSpatialMax');
   await ready(page);
   actions.push('compose '+question);
   await page.type('#mxAskInput',question);
   await click('#mxAskSend');
 }
 async function ask(question,expect={}){
   const before=(await receipts()).length;
   const wait=detect(page,asked);
   await submit(question);
   const res=await wait;
   assert.equal(res.status(),200,question);
   const result=await res.json();
   await ready(page);await frame();
   const view=await selection(),events=(await receipts()).slice(before);
   const action=result.uiAction;
   const evidence=(result.structured?.supportingEvidence||[]).map(x=>[x.recordRef,x.sourceType]);
   const sanitize=ev=>ev&&Object.fromEntries(Object.entries(ev).filter(([key])=>key!=='conversationId'));
   const answer={question,session:sessionLabel(result.sessionId),owner:result.workspaceOwnership?.owner,
     evidence,prose:result.prose,tenant:view.tenantId,selected:view.selectedId,knowledge:result.context?.tenantWorkspace?.knowledge,
     approvals:result.structured?.metadata?.pendingCounts?.total,status:result.metadata?.navigationStatus,
     request:sanitize(action),events:events.map(sanitize),mode:view.mode};
   answers.push(answer);
   check('conversation '+question,result.sessionId===conversation);
   if(!expect.nav){
     check('no unintended navigation '+question,!events.length&&!action);
     check('visible answer '+question,await visible('#maxWorkspace')&&(await thread()).includes(result.prose.split('\n')[0]));
   }
   if(expect.refs){
     check('citations '+question,answer.owner==='spatial_investigation'&&equal(evidence,expect.refs.map(id=>[id,id===objective?'operator_objectives':'prospect_workspace']))&&
       expect.refs.every(id=>result.prose.includes(id))&&expect.names.every(s=>result.prose.includes(s)),answer);
   }
   if(expect.nav){
     const [mode,target,anchor]=expect.nav;
     const ev=events[0];
     const surface=anchor?'.lw-company-detail h3':mode==='spatial'?'#lwBusinessCanvas':'.lw-detail h3';
     answer.visible=await visible(surface);
     answer.completion=(await thread()).includes(mode==='spatial'?'Workspace mode rendered: spatial.':'Workspace record rendered: '+target+' ('+mode+').');
     answer.panelFront=mode==='spatial'?null:await page.$eval('[data-panel-id=details] .panel-body',n=>{
       const r=n.getBoundingClientRect();return n.contains(document.elementFromPoint(r.x+r.width/2,r.y+r.height/2));
     });
     answer.display=await text(surface);
     if(mode!=='spatial'){
       answer.geometry=await geometry();
       const g=answer.geometry;
       check('exposed '+question,g.area.height>0&&g.body.front&&g.body.height>0,g);
     }
     check('render '+question,answer.owner==='spatial_navigation'&&answer.status==='requested'&&events.length===1&&
       ev.status==='surface_rendered'&&ev.tenantId==='1'&&ev.actorId==='73'&&ev.conversationId===conversation&&
       ev.mode===mode&&view.mode===mode&&ev.targetId===target&&ev.anchorId===anchor&&view.selectedId===(anchor||target)&&
       ['type','conversationId','requestGeneration','sessionGeneration','tenantId','actorId','mode','targetId','anchorId'].every(k=>ev[k]===action[k])&&
       answer.completion&&answer.visible&&(mode==='spatial'||answer.display.includes(anchor?A.company:'Robin Pine'))&&!await visible('#maxWorkspace'),answer);
   }
   if(expect.pending!==undefined)check('queue '+expect.pending,answer.approvals===expect.pending&&
     (expect.pending!==null||/unavailable/i.test(answer.prose)),answer);
   if(expect.knowledge)check('knowledge '+expect.knowledge,answer.knowledge?.count===expect.knowledge,answer);
   if(expect.clarify)check('clarification '+question,/which|unavailable|ambiguous|specify/i.test(answer.prose),answer);
   if(expect.shot)await shot(expect.shot);
   return answer;
 }
 await click('[data-lens=objectives]');await click('[data-objective-id="'+objective+'"] .objective-open');
 const selected={refs:[objective],names:[A.objective,'active']};
 await ask(summary,{...selected,shot:'08-grounded'});
 await ask('Explain missing information for the selected record.',{...selected,names:[...selected.names,'execution_state']});
 await ask('Summarize pinned Details.',{refs:[first],names:['Robin Pine','follow_up']});
 await ask('Compare the selected record with pinned Investigation.',{refs:[objective,second],names:[A.objective,'Lee Pine'],shot:'09-compare'});
 await ask('Summarize the pinned record.',{clarify:true});
 await ask('Could you open the one I was just looking at?');
 await ask('Tell me about the selected record.',selected);
 await close();
 await click('[data-lens=operations]');await click('#lwBusinessOrbit [data-domain-id=acquisition]');await click(select(first));
 await ask('Reveal the selected record in Focus.',{nav:['focus',first],shot:'10-focus'});
 await ask('Reveal pinned Details in Explore.',{nav:['explore',first],shot:'11-reveal'});
 await ask('Follow related company in Focus.',{nav:['focus',company,first],shot:'12-follow'});
 await ask('Switch to Spatial mode.',{nav:['spatial',first],shot:'13-spatial'});
 await ask(approvals,{pending:2,knowledge:3});
 await close();
 await snap('conversation');
 step('D');
 await click('[data-lw-mode=focus]');
 await shot('13b-manual-focus');
 report.manual=await geometry();
 check('manual Focus exposed',(await selection()).mode==='focus'&&report.manual.area.height>0&&report.manual.body.front,report.manual);
 await click('[data-lw-mode=explore]');
 if(await visible('.lw-company-back'))await click('.lw-company-back');
 await click(pin('investigation'));await click(pin('details'));
 check('unpin',(await selection()).panels.every(p=>!p.pinned));
 await click(pin('details'));await click(select(second));await click(pin('investigation'));await click(select(first));
 const beforeMove=await state('docked');
 await key(details+' .grip','ArrowRight');
 const moved=await state('moved');
 await key(details+' .resize','ArrowLeft');
 const sized=await state('resized');
 check('moved and resized',moved.layout[0].dock==='floating'&&!equal(beforeMove.layout,moved.layout)&&sized.layout[0].width<moved.layout[0].width);
 await key('[aria-label="Minimize investigation panel"]');
 check('minimized',!await visible(inv));
 await key('.panel-tabs button:last-child');
 check('restored',await visible(inv));
 await click('#cdWorkspaceLock');
 await key(details+' .grip','ArrowUp');await key(details+' .resize','ArrowDown');
 const locked=await state('locked');
 check('locked',locked.locked&&equal(locked.layout,sized.layout)&&await page.$eval(details+' select',n=>n.disabled));
 await shot('14-lock');
 await click('[data-lens=objectives]');await click('[data-objective-id="'+objective+'"] .objective-open');
 check('distinct reveal origin',(await selection()).selectedId===objective);
 await ask('Reveal pinned Details in Explore.',{nav:['explore',first]});
 const av=await state('coordinated');
 check('pin continuity after Max',equal(av.layout,locked.layout)&&av.locked&&av.panels.every(p=>p.pinned));
 await snap('direct');

 async function refresh(label,missing=false){
   const request=detect(page,deck);
   await key('[aria-label="Refresh workspace"]');
   const result=await model(request,1,label,missing);
   await frame();
   return result;
 }
 const hit=async selector=>page.$eval(selector,n=>{
   const r=n.getBoundingClientRect();
   const top=document.elementFromPoint(r.x+r.width/2,r.y+r.height/2);
   return {front:n.contains(top),obscurer:top?.closest('[data-panel-id]')?.dataset.panelId};
 });
 const checkExposure=async()=>page.evaluate(()=>{
   const nodes=[...document.querySelectorAll('[data-panel-id=details] .panel-body,[data-panel-id=details] h3,#lwBusinessOrbit [data-object-id]')];
   return nodes.map(n=>{
     const r=n.getBoundingClientRect();
     let samples=0,front=0;
     for(let y=r.top+1;y<r.bottom;y+=4)for(let x=r.left+1;x<r.right;x+=4){
       samples++;if(n.contains(document.elementFromPoint(x,y)))front++;
     }
     return {target:n.dataset.objectId||n.className||n.tagName,front,samples};
   });
 });
 report.afterReveal=await hit('.lw-detail h3');
 report.exposure=await checkExposure();
 check('visible pinned Details after render receipt',report.exposure.find(n=>n.target==='panel-body').front>0,report.exposure);
 await shot('15-locked-reveal');
 report.acknowledgement=(await thread()).split('Workspace record rendered: ').at(-1).slice(0,60);
 if(!report.afterReveal.front){
   await key('.panel-tabs button:nth-child(2)');
   report.afterTab=await hit('.lw-detail h3');
   await click('#cdWorkspaceLock');
   await key('.panel-tabs button:nth-child(2)');
   report.afterUnlock=await hit('.lw-detail h3');report.unlockedExposure=await checkExposure();
   await shot('15b-unlocked');
   await click('#cdWorkspaceLock');
 }
 await click('[data-lens=operations]');
 await snap('locked reveal');
 step('E');
 await f.db.query("INSERT INTO pending_comments(client_id,status,channel) VALUES(1,'pending','facebook')");
 await snap('owner new approval',['pending_comments']);
 await ask(approvals,{pending:3});await close();
 await refresh('added');await brief('16-added',3);
 await snap('observe new approval');
 await f.db.query(`UPDATE pending_comments SET status='approved' WHERE client_id=1 AND channel='linkedin';
   UPDATE content_recommendations SET recommended_direction='Check hospital access' WHERE client_id=1 AND tenant_id='1' AND status='pending';
   INSERT INTO knowledge_nodes(tenant_id,id,type,created_at,updated_at,body)
      VALUES('1','additional','company',now(),now(),'{"name":"Meadow Clinics"}');
   UPDATE prospects SET first_name='Rory',company_id=NULL WHERE client_id=1 AND first_name='Robin'`);
 await snap('owner changes',['pending_comments','knowledge_nodes','content_recommendations','prospects']);
 await ask(summary,{refs:[first],names:['Rory Pine'],knowledge:4,shot:'17-updated'});
 await ask('Follow related company in Focus.',{clarify:true});
 await ask(approvals,{pending:2,knowledge:4});await close();
 await refresh('changed');
 check('updated prospect and removed relationship',(await text(details)).includes('Rory Pine')&&!(await page.$('.lw-company-link')),await text(details));
 await shot('18-updated-field');
 await snap('observe changes');
 await f.db.query('ALTER TABLE pending_comments RENAME COLUMN status TO held');
 try{
   await refresh('interrupted',true);
   await brief('19-unavailable',null);
   await ask(approvals,{pending:null,shot:'20-unavailable-max'});await close();
 } finally {await f.db.query('ALTER TABLE pending_comments RENAME COLUMN held TO status')}
 await refresh('recovery');
 await brief('21-recovered',2);
 await ask(approvals,{pending:2,shot:'22-recovered-max'});await close();
 await snap('restored');
 // Reach the current, visible Content surface by the operator's field control.
 await key('#lwFieldCrumbs button');
 await click('#lwBusinessOrbit [data-domain-id=content]');
 await shot('22b-content');
 report.contentSurface=await page.evaluate(()=>({
    summary:document.querySelector('#lwBusinessOrbit [data-domain-id=content] .node-note').textContent,
    drawerVisible:!document.querySelector('#cdDomainDrawer').hidden,
    titleInField:document.querySelector('.lw-field-root').innerText.includes('Check hospital access')
 }));
 await key('#lwFieldCrumbs button');
 await click('#lwBusinessOrbit [data-domain-id=acquisition]');
 await snap('content surface');
 const previous=await state('before switch');
 step('F');
 async function swap(c,fail){
   const cdp=await page.createCDPSession();
   await cdp.send('Fetch.enable',{patterns:[{urlPattern:f.origin+asked,requestStage:'Response'}]});
   try{
     const paused=new Promise(r=>cdp.once('Fetch.requestPaused',r));
     const old=await selection();
     await submit(summary);
     const event=await paused;
     assert.equal(event.responseStatusCode,200);
     const data=await cdp.send('Fetch.getResponseBody',{requestId:event.requestId});
     const body=Buffer.from(data.body,data.base64Encoded?'base64':'utf8');
     assert.equal(JSON.parse(body).structured.supportingEvidence[0].recordRef,old.selectedId);
     await close();
     const next=detect(page,deck);
     actions.push('selector '+c.id);
     await change(page,String(c.id));
     await model(next,c.id,'switch '+c.id);
     await frame();
     const start=await selection(),before=await receipts();
     const arrival=detect(page,asked);
     await cdp.send('Fetch.fulfillRequest',fail?
       {requestId:event.requestId,responseCode:503,body:''}:
       {requestId:event.requestId,responseCode:200,responseHeaders:event.responseHeaders,body:body.toString('base64')});
     const response=await arrival;
     await response.buffer();
     await frame();
     const after=await selection();
     late.push({from:old.tenantId,to:after.tenantId,previous:old.selectedId,http:response.status(),thread:(await thread()).length});
     check('late '+response.status(),response.status()===(fail?503:200)&&equal(after,start)&&equal(before,await receipts())&&
        !await sid()&&!await thread()&&after.panels.every(p=>!p.recordId||p.recordId.startsWith(c.id+':')));
     const shown=await text('.lw-field-root')+' '+await thread()+' '+await text('#lcBriefLines');
     check('authorized option '+c.id,await page.$eval('select[aria-label="Active business workspace"]',s=>s.selectedOptions[0].textContent)===c.name);
     check('no prior business in field '+c.id,!(fail?/Marble Private|Dune Capital|Robin Stone|collateral guidance|bridge lending/i:/Juniper Commercial|Orchard Medical|Rory Pine|clinic cleaning|hospital access/i).test(shown),shown.slice(0,800));
   }finally{await cdp.send('Fetch.disable');await cdp.detach()}
 }
 await swap(B,false);
 await state('B');
 await shot('23-lending');
 await brief('24-lending-brief',0);
 await snap('second business',init);
 conversation=await open(10,'lending');await close();
 await snap('second Max',contexts);
 await click('#lwBusinessOrbit [data-domain-id=acquisition]');
 const loan='10:prospect:20000000-0000-4000-8000-000000000010';
 await click(select(loan));
 await ask(summary,{refs:[loan],names:['Robin Stone'],knowledge:1,shot:'25-lending-max'});
 await ask(approvals,{pending:0,knowledge:1});
 await close();
 await click('.lw-company-link');
 check('lender relationship',(await text('.lw-company-detail')).includes(B.company));
 await click('.lw-company-back');
 await swap(A,true);
 await shot('26-return');
 await brief('27-return-brief',2);
 await snap('tenant return');
 const recovered=async name=>{
   const r=await state(name);
   check(name+' restore',r.selected===first&&r.locked&&r.panels[0].recordId===first&&r.panels[0].pinned&&
     equal(r.layout,previous.layout)&&r.mode===previous.mode&&r.tenant==='1'&&(await text(details)).includes('Rory Pine'),r);
 };
 await recovered('A again');
 conversation=await open(1,'returnMax');
 await ask(summary,{refs:[first],names:['Rory Pine'],knowledge:4});
 step('G');
 const beforeClose=await thread();
 await close();await state('closed Max');
 await click('#cdSpatialMax');await ready(page);
 await recovered('reopened Max');
 check('same thread',await sid()===conversation&&await thread()===beforeClose);
 await close();
 await snap('Max reopen');
 const cookies=async()=>JSON.stringify((await page.cookies()).map(c=>[c.name,c.value]));
 const authenticated=await cookies();
 async function returning(name,go){
   const next=detect(page,deck);
   await go();
   await core(page,'1');
   await model(next,1,name);
   await recovered(name);
   check(name+' session',await cookies()===authenticated);
 }
 actions.push('leave via workspace navigation');
 await Promise.all([page.waitForNavigation(),page.click('a[href="/admin/clients"]')]);
 report.left=new URL(page.url()).pathname;
 await page.waitForSelector('.pf-nav-link[href="/command-deck"]',{visible:true});
 await returning('workspace return',async()=>{actions.push('command link');await Promise.all([page.waitForNavigation(),page.click('a[href="/command-deck"]')])});
 await snap('leave and return');
 await returning('reload',async()=>{actions.push('reload');await page.reload()});
 await snap('reload');
 await f.verify('before stop');
 await f.stop();await f.start();await f.verify('restart');
 await snap('restart');
 await returning('restart return',async()=>{actions.push('reconnect');await page.reload()});
 await shot('28-restart');
 conversation=await open(1,'restartMax');
 await ask(approvals,{pending:2,knowledge:4});await close();
 await snap('reuse');
 const expired=await f.db.query(`UPDATE session SET expire=now()-interval '1 minute' WHERE expire>now()`);
 assert.equal(expired.rowCount,1);
 actions.push('reload expired');
 await page.reload();
 report.expired=new URL(page.url()).pathname;
 check('expired gate',report.expired==='/login'&&!await visible('#lwBusinessCanvas'),report.expired);
 async function relog(label){
   actions.push('login email','login password','submit');
   const next=detect(page,deck);
   await page.type('input[name=email]','admin@synthetic.invalid');
   await page.type('input[name=password]','Synthetic-Pass-007r!');
   await Promise.all([page.waitForNavigation(),page.click('button[type=submit]')]);
   await core(page,'1');
   await model(next,1,label);
   await recovered(label);
   check(label+' fresh cookie',await cookies()!==authenticated);
   await snap(label,['users']);
 }
 await relog('reauth');
 await click('.pf-nav-tools summary');
 await Promise.all([page.waitForNavigation(),page.click('.pf-nav-logout')]);
 actions.push('logout');
 report.logout=new URL(page.url()).pathname;
 check('logout gate',report.logout==='/login'&&!await visible('#lwBusinessCanvas'),report.logout);
 await relog('after logout');
 await shot('29-reauth');
 conversation=await open(1,'freshMax');
 await ask(summary,{refs:[first],names:['Rory Pine'],knowledge:4});
 await close();await snap('fresh context');
 step('cleanup');
 const h=await history(f);
 report.contexts=h.contexts.map((c,i)=>[c.tenant_id,c.version,h.events[i]?.version,h.events[i]?.xid===c.xid,c.transient]);
 const pairWrites=contexts.map(table=>traceWrites(f.readTrace(),table));
 check('exactly two pairs',equal(pairWrites,[2,2]),pairWrites);
 check('two atomic contexts',h.events.length===2&&equal(report.contexts,[['1',1,1,true,false],['10',1,1,true,false]])&&
   h.contexts.every((c,i)=>c.client_id===h.events[i].client_id&&c.at===h.events[i].at&&h.events[i].prior===null));
 report.exactAmbiguous=answers.filter(v=>v.status==='clarification_required').length;
 await f.verify('final');
 await b.close();closed=true;
 await f.stop();
 await snap('shutdown');
 const trace=f.readTrace();
 report.sql={queries:trace.filter(q=>q.digest).length,ddl:trace.filter(q=>q.ddl).length,failures:{}};
 for(const q of trace.filter(q=>q.sqlstate)){
   const k=[q.route,q.sqlstate,q.tables.join(',')].join(' ');
   report.sql.failures[k]=(report.sql.failures[k]||0)+1;
 }
 check('runtime DDL',!report.sql.ddl);
 check('no external responses or browser errors',!errors.length,errors);
 check('browser stopped',b.process().exitCode!==null||b.process().signalCode!==null);
 step('end');
 assert.deepEqual(issues,[]);
});
