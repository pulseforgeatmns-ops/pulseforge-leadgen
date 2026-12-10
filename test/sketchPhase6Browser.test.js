'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');const path=require('node:path');const http=require('node:http');const crypto=require('node:crypto');
const puppeteer=require('puppeteer');
const html=fs.readFileSync(path.join(__dirname,'../public/command-deck.html'),'utf8');
const studio=html.match(/<!-- Sketch Studio is a single immersive layer inside Command Deck\. -->([\s\S]*?)<!-- Max Intelligence Workspace/)[1];
const css=fs.readFileSync(path.join(__dirname,'../public/command-deck/sketch-studio.css'),'utf8');
const shellJs=fs.readFileSync(path.join(__dirname,'../public/command-deck/sketch-studio.js'),'utf8');
const canvasJs=fs.readFileSync(path.join(__dirname,'../public/command-deck/sketch-studio-canvas.js'),'utf8');
const digest=bytes=>crypto.createHash('sha256').update(bytes).digest('hex');
const chrome=process.env.SKETCH_TEST_CHROME_PATH;
const browserTest=chrome?test:test.skip;
const identity={tenantId:'11',objectiveId:'obj-1',siteId:'site-1'};
function siteHtml(revision){return `<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><style>*{box-sizing:border-box}body{margin:0;background:${revision===1?'#f5efe4':'#e9efe9'};color:#193640;font-family:Arial}nav{display:flex;align-items:center;justify-content:space-between;padding:25px 5vw;border-bottom:1px solid #19364044}nav strong{font-family:Georgia;font-size:26px}nav span{font-size:12px;letter-spacing:.17em}main{display:grid;grid-template-columns:1fr 1fr;min-height:650px;padding:5vw;align-items:center;gap:4vw}h1{font:400 clamp(42px,6vw,92px)/.98 Georgia;margin:0}p{font-size:18px;line-height:1.55;max-width:40ch}.button{display:inline-block;padding:15px 23px;background:#193640;color:white;border-radius:3px}.art{height:480px;background:radial-gradient(circle at 55% 35%,#e7bf77 0 17%,transparent 18%),linear-gradient(125deg,#426069,#213f49);border-radius:220px 220px 8px 8px;box-shadow:24px 24px 0 #d8b87755}@media(max-width:700px){nav{padding:19px}nav span{display:none}main{grid-template-columns:1fr;gap:32px;padding:35px 20px}.art{height:300px;order:-1}p{font-size:15px}}</style></head><body><nav><strong>Northline</strong><span>SPACES WITH PURPOSE</span></nav><main><div><h1>${revision===1?'Room to<br>reimagine.':'A place for<br>what’s next.'}</h1><p>Thoughtfully designed spaces for the life you want to live.</p><span class="button">Explore the collection</span></div><div class="art"></div></main></body></html>`;}
function fixture(shots,{maxAvailable=true}={}){let turns=0,failFirst=true,admissions=0,shellReads=0;const keys=[];
 const server=http.createServer((req,res)=>{const url=new URL(req.url,'http://localhost');
  if(/execute|render|publish|approve/.test(url.pathname))admissions++;
  if(url.pathname==='/api/v1/sketch/studio/shell'){shellReads++;res.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify({schemaVersion:'sketch.studio.shell.v1',...identity,currentRevisionId:'rev-2',approvedRevisionId:'rev-1',snapshot:{schemaVersion:'sketch.studio.snapshot.v1',...identity,actorId:'actor-1',selectedRevisionId:'rev-1',comparedRevisionId:null,viewport:'desktop',inspectorOpen:false,taskId:'task-1',originView:'living_workspace',version:2},task:{taskId:'task-1',state:'completed'}}));return;}
  if(url.pathname==='/api/v1/sketch/studio/canvas'){const rev=url.searchParams.get('revisionId')||'rev-1',comp=url.searchParams.get('comparedRevisionId');
   const selection={schemaVersion:'sketch.canvas.selection.v1',...identity,revisionId:rev,comparedRevisionId:comp,viewport:url.searchParams.get('viewport')||'desktop',pagePath:url.searchParams.get('pagePath')||'/',scaleMode:url.searchParams.get('scaleMode')||'fit'};
   const make=id=>({revisionId:id,parentRevisionId:id==='rev-2'?'rev-1':null,createdAt:'2026-12-10T00:00:00Z',revisionHash:(id==='rev-1'?'a':'b').repeat(64),state:id==='rev-1'?'approved':'draft',pages:['/','/about'],render:{status:'completed',screenshots:['desktop','tablet','mobile'].map(viewport=>({viewport,artifactId:`${id}-${viewport}`,sha256:digest(shots[`${id}-${viewport}`]),width:viewport==='desktop'?1440:viewport==='tablet'?768:390,height:viewport==='mobile'?844:900})),findings:[{viewport:'desktop',route:'/',criterion:'keyboard_focus',verdict:'pass',detail:'Keyboard focus reached controls',simulated:false}]},creative:{brief:{visualDirection:'Warm editorial spaces with confident contrast.'},designSystem:{tokens:[{name:'color',value:'Deep teal'}]},concept:null,critique:null},artifacts:[{artifactId:`${id}-source`,kind:'source_bundle',manifestHash:(id==='rev-1'?'c':'d').repeat(64)}]});
   res.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store','X-Sketch-Max-Turn-Available':String(maxAvailable)});res.end(JSON.stringify({schemaVersion:'sketch.canvas.view.v1',selection,currentRevisionId:'rev-2',approvedRevisionId:'rev-1',history:[{revisionId:'rev-1',state:'approved'},{revisionId:'rev-2',state:'draft'}],selected:make(rev),compared:comp?make(comp):null,changed:!!comp}));return;}
  if(url.pathname==='/api/v1/sketch/studio/screenshot'){const id=url.searchParams.get('artifactId'),bytes=shots[id];if(!bytes||digest(bytes)!==url.searchParams.get('sha256')){res.writeHead(404);res.end();return;}res.writeHead(200,{'Content-Type':'image/png','Cache-Control':'no-store'});res.end(bytes);return;}
  if(url.pathname==='/api/v1/sketch/studio/turn'){turns++;let body='';req.on('data',x=>body+=x);req.on('end',()=>{const turn=JSON.parse(body);keys.push(turn.idempotencyKey);if(failFirst){failFirst=false;res.writeHead(503,{'Content-Type':'application/json'});res.end('{"error":"unavailable"}');return;}res.writeHead(200,{'Content-Type':'application/json'});res.end(JSON.stringify({schemaVersion:'sketch.studio.feedback.v1',turnId:turn.turnId,status:'clarification_required',conversationSessionId:'session-1',reply:'Which headline would you prefer?',taskId:null,revisionId:turn.baseRevisionId,clarification:'Choose a headline',uncertainty:''}));});return;}
  if(url.pathname==='/api/v1/sketch/studio/snapshot'){res.writeHead(503);res.end();return;}
  if(url.pathname==='/api/v1/sketch/studio/events'){res.writeHead(200,{'Content-Type':'application/json'});res.end('{"schemaVersion":"sketch.studio.events.v1","cursor":0,"events":[]}');return;}
  if(url.pathname==='/favicon.ico'){res.writeHead(204);res.end();return;}
  res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(`<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><style>body{margin:0;background:#ece8df}.pf-sr-only{position:absolute!important;width:1px!important;height:1px!important;padding:0!important;margin:-1px!important;overflow:hidden!important;clip:rect(0,0,0,0)!important;white-space:nowrap!important;border:0!important}</style><style>${css}</style></head><body><button id="origin">Origin</button><div id="maxWorkspace" role="dialog" aria-modal="true" hidden><textarea id="mxAskInput"></textarea></div>${studio}<script>window.activeTenant=11;window.PulseforgeTenantCoordinator={getActiveClientId:()=>window.activeTenant};window.PulseforgeMaxWorkspaceSession={currentId:()=>null};</script><script>${shellJs}</script><script>${canvasJs}</script></body></html>`);
 });return {server,get turns(){return turns;},get keys(){return keys;},get admissions(){return admissions;},get shellReads(){return shellReads;}};}
browserTest('integrated canvas, comparison, inspector, collaboration replay and restoration',async()=>{
 const browser=await puppeteer.launch({headless:true,executablePath:chrome,args:['--no-sandbox','--disable-setuid-sandbox','--disable-background-networking'],pipe:true});
 let fx;try{const shots={};const artPage=await browser.newPage();for(const id of ['rev-1','rev-2'])for(const [viewport,width,height] of [['desktop',1440,900],['tablet',768,1024],['mobile',390,844]]){
  await artPage.setViewport({width,height,deviceScaleFactor:1});await artPage.setContent(siteHtml(id==='rev-1'?1:2));shots[`${id}-${viewport}`]=await artPage.screenshot({type:'png',fullPage:true});}
  await artPage.close();fx=fixture(shots);await new Promise(resolve=>fx.server.listen(0,'127.0.0.1',resolve));const url=`http://127.0.0.1:${fx.server.address().port}/command-deck`;
  const page=await browser.newPage();await page.setViewport({width:1440,height:900});await page.goto(url);
  await page.evaluate(()=>window.PulseforgeSketchStudio.open({schemaVersion:'sketch.studio.open.v1',...{tenantId:'11',objectiveId:'obj-1',siteId:'site-1'},entry:'sketch_objective',revisionId:null,artifactId:null}));
  await page.waitForFunction(()=>!document.getElementById('skCanvasControls').hidden);
  await page.waitForFunction(()=>!document.getElementById('skPrimaryImage').hidden);
  assert.equal(await page.$eval('#skRevisionSelect',e=>e.value),'rev-1');
  await page.select('#skCompareSelect','rev-2');await page.waitForFunction(()=>!document.getElementById('skCompareImage').hidden);
  assert.equal(await page.$eval('#skPreviewArea',e=>e.dataset.compare),'true');
  await page.select('#skPageSelect','/about');await page.waitForFunction(()=>document.getElementById('skPrimaryMissing').textContent.includes('No verified screenshot'));
  await page.select('#skPageSelect','/');await page.waitForFunction(()=>!document.getElementById('skPrimaryImage').hidden);
  await page.click('#skScaleToggle');await page.waitForFunction(()=>document.getElementById('skPreviewArea').dataset.scale==='actual');
  await page.click('#skScaleToggle');
  await page.click('#skInspectorToggle');await page.waitForFunction(()=>document.querySelectorAll('#skInspectorSections section').length>=7);
  assert.equal(await page.$eval('#skInspector',e=>e.hidden),false);
  assert.equal(await page.$eval('#skPreviewMode',e=>e.disabled),true);
  assert.equal(await page.$eval('#sketchStudio',e=>e.querySelectorAll('iframe').length),0);
  const priorShellReads=fx.shellReads;
  const artifactAuthorization=page.waitForResponse(r=>r.url().includes('/api/v1/sketch/studio/shell?')&&r.url().includes('artifactId='));
  await page.click('[aria-label="Open source bundle artifact rev-1-source"]');
  await artifactAuthorization;
  assert.ok(fx.shellReads>priorShellReads);
  await page.type('#skTurnInput','Make the hero warmer');await page.click('#skTurnSend');await page.waitForFunction(()=>document.getElementById('skTurnStatus').textContent.includes('Retry'));
  await page.click('#skTurnSend');await page.waitForFunction(()=>document.getElementById('skTurnStatus').textContent.includes('clarification'));
  assert.equal(fx.turns,2);assert.equal(fx.keys[0],fx.keys[1]);assert.equal(fx.admissions,0);
  await page.reload();await page.waitForFunction(()=>!document.getElementById('skCanvasControls').hidden);
  assert.equal(await page.$eval('#skCompareSelect',e=>e.value),'rev-2');
  for(const [name,width,height] of [['desktop',1440,900],['tablet',820,1100],['mobile',390,844]]){
    await page.setViewport({width,height,deviceScaleFactor:1});await page.click('[data-sk-viewport="'+name+'"]');await page.waitForFunction(v=>document.getElementById('skViewport').textContent===v.toUpperCase()+' VIEW',{},name);
    await page.waitForFunction(()=>!document.getElementById('skPrimaryImage').hidden);
    if(name==='desktop')await page.click('#skInspectorToggle');
    assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
    if(process.env.SKETCH_SCREENSHOT_DIR)await page.screenshot({path:path.join(process.env.SKETCH_SCREENSHOT_DIR,`sketch-canvas-${name}.png`),fullPage:true});
    if(name==='desktop')await page.click('#skInspectorToggle');
  }
  await page.evaluate(()=>{window.activeTenant=12;document.dispatchEvent(new Event('pulseforge:tenant-changed'));});
  assert.equal(await page.$eval('#sketchStudio',e=>e.hidden),true);assert.equal(fx.admissions,0);await page.close();
 }finally{if(fx){fx.server.closeAllConnections();await new Promise(resolve=>fx.server.close(resolve));}await browser.close();}
});
