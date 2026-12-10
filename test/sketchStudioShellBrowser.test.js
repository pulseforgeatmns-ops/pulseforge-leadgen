'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const puppeteer = require('puppeteer');

const html = fs.readFileSync(path.join(__dirname,'../public/command-deck.html'),'utf8');
const studio = html.match(/<!-- Sketch Studio is a single immersive layer inside Command Deck\. -->([\s\S]*?)<!-- Max Intelligence Workspace/)[1];
const css = fs.readFileSync(path.join(__dirname,'../public/command-deck/sketch-studio.css'),'utf8');
const js = fs.readFileSync(path.join(__dirname,'../public/command-deck/sketch-studio.js'),'utf8');
const response = { schemaVersion:'sketch.studio.shell.v1',tenantId:'11',objectiveId:'obj-1',siteId:'site-1',currentRevisionId:'rev-1',approvedRevisionId:null,
  snapshot:{ schemaVersion:'sketch.studio.snapshot.v1',tenantId:'11',actorId:'actor-1',objectiveId:'obj-1',siteId:'site-1',selectedRevisionId:'rev-1',comparedRevisionId:null,viewport:'tablet',inspectorOpen:false,taskId:'task-1',originView:'living_workspace',version:1 },
  task:{taskId:'task-1',state:'running'} };
const intent = entry => ({ schemaVersion:'sketch.studio.open.v1',tenantId:'11',objectiveId:'obj-1',siteId:'site-1',entry,artifactId:entry==='objective_artifact'?'art-1':null });
function server() {
  let reads=0, status=200;
  const s=http.createServer((req,res)=>{
    if (req.method !== 'GET') { res.writeHead(405);res.end();return; }
    if (req.url.startsWith('/api/v1/sketch/studio/shell')) { reads++;res.writeHead(status,{'Content-Type':'application/json','Cache-Control':'no-store'});res.end(JSON.stringify(status===200?response:{error:'forbidden'}));return; }
    if (req.url.startsWith('/favicon')) {res.writeHead(204);res.end();return;}
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
    res.end(`<!doctype html><html><head><meta name="viewport" content="width=device-width, initial-scale=1"><style>body{margin:0;background:#eae6dd;font-family:Arial}#origin{margin:30px}</style><style>${css}</style></head><body><button id="origin">Origin</button><div id="maxWorkspace" role="dialog" aria-modal="true" hidden><textarea id="mxAskInput"></textarea></div>${studio}<script>window.PulseforgeTenantCoordinator={getActiveClientId:()=>window.activeTenant||11};window.activeTenant=11;</script><script>${js}</script></body></html>`);
  });
  return {s, get reads(){return reads;},set status(v){status=v;}};
}
const chrome = process.env.SKETCH_TEST_CHROME_PATH;
const browserTest = chrome ? test : test.skip;
browserTest('Studio entry, return, focus, deep link, access and responsive shell', async () => {
  const fixture=server();await new Promise(resolve=>fixture.s.listen(0,'127.0.0.1',resolve));
  const url=`http://127.0.0.1:${fixture.s.address().port}/command-deck`;
  let browser;
  try {
    browser=await puppeteer.launch({headless:true,executablePath:chrome,
      args:['--no-sandbox','--disable-setuid-sandbox','--disable-background-networking','--disable-dev-shm-usage'],pipe:true});
    const page=await browser.newPage(); await page.setViewport({width:1440,height:900}); await page.goto(url);
    await page.focus('#origin');
    for (const entry of ['sketch_objective','objective_artifact','command_deck_link']) {
      await page.evaluate(value=>window.PulseforgeSketchStudio.open(value),intent(entry));
      assert.equal(await page.$eval('#sketchStudio',e=>e.dataset.phase),'ready');
      assert.equal(await page.$eval('#skCanvasState',e=>e.textContent),'RUNNING');
      assert.equal(await page.$eval('#skViewport',e=>e.textContent),'TABLET VIEW');
      assert.equal(await page.evaluate(()=>document.activeElement.id),'skClose');
      assert.equal(await page.$eval('#sketchStudio',e=>e.getAttribute('aria-modal')),'true');
      assert.equal(await page.$eval('#origin',e=>e.inert),true);
      await page.click('#skInspectorToggle');assert.equal(await page.$eval('#skInspector',e=>e.hidden),false);
      await page.keyboard.press('Escape');assert.equal(await page.$eval('#skInspector',e=>e.hidden),true);
      await page.keyboard.press('Escape');assert.equal(await page.evaluate(()=>document.activeElement.id),'origin');
    }
    await page.evaluate(()=>{ document.getElementById('maxWorkspace').hidden=false;document.getElementById('mxAskInput').value='A draft worth keeping';document.getElementById('mxAskInput').focus(); });
    await page.evaluate(value=>window.PulseforgeSketchStudio.open(value),intent('max_conversation'));
    assert.equal(await page.$eval('#maxWorkspace',e=>e.hidden),true);
    assert.equal(await page.$eval('#sketchStudio',e=>e.hidden),false);
    await page.click('#skClose');
    assert.equal(await page.$eval('#maxWorkspace',e=>e.hidden),false);
    assert.equal(await page.$eval('#mxAskInput',e=>e.value),'A draft worth keeping');
    assert.equal(await page.evaluate(()=>document.activeElement.id),'mxAskInput');
    await page.evaluate(()=>document.getElementById('maxWorkspace').hidden=true);
    await page.goto(`${url}?sketchSite=site-1&sketchObjective=obj-1`);
    await page.waitForFunction(()=>window.PulseforgeSketchStudio?.state()==='ready');
    const before=fixture.reads;await page.reload();await page.waitForFunction(()=>window.PulseforgeSketchStudio?.state()==='ready');
    assert.equal(fixture.reads,before+1);
    await page.evaluate(()=>{window.activeTenant=12;document.dispatchEvent(new Event('pulseforge:tenant-changed'));});
    assert.equal(await page.$eval('#sketchStudio',e=>e.hidden),true);
    await page.evaluate(()=>window.activeTenant=11);
    fixture.status=403;
    await page.evaluate(value=>window.PulseforgeSketchStudio.open(value),intent('sketch_objective'));
    assert.equal(await page.$eval('#sketchStudio',e=>e.dataset.phase),'access_lost');
    await page.click('#skClose'); fixture.status=200;
    response.snapshot.inspectorOpen=true;
    await page.evaluate(value=>window.PulseforgeSketchStudio.open(value),intent('sketch_objective'));
    assert.equal(await page.$eval('#skInspector',e=>e.hidden),false);
    await page.click('#skClose'); response.snapshot.inspectorOpen=false;
    for (const [name,width,height] of [['desktop',1440,900],['tablet',820,1100],['mobile',390,844]]) {
      await page.setViewport({width,height,deviceScaleFactor:1});
      await page.evaluate(value=>window.PulseforgeSketchStudio.open(value),intent('sketch_objective'));
      assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
      assert.equal(await page.evaluate(()=>document.activeElement.id),'skClose');
      if (process.env.SKETCH_SCREENSHOT_DIR) await page.screenshot({path:path.join(process.env.SKETCH_SCREENSHOT_DIR,`sketch-studio-${name}.png`),fullPage:true});
      await page.click('#skClose');
    }
    await page.emulateMediaFeatures([{name:'prefers-reduced-motion',value:'reduce'}]);
    await page.evaluate(value=>window.PulseforgeSketchStudio.open(value),intent('sketch_objective'));
    assert.equal(await page.$eval('.sk-stage-card',e=>getComputedStyle(e).animationDuration),'1e-05s');
    await page.close();
  } finally { if (browser) await browser.close();fixture.s.closeAllConnections();await new Promise(resolve=>fixture.s.close(resolve)); }
});
