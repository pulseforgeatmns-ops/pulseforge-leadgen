'use strict';
const {test}=require('node:test');const assert=require('node:assert/strict');
const fs=require('node:fs');const path=require('node:path');
const {sha256}=require('../packages/max/sketch/ArtifactManifest');
const {createSketchPublicationCandidateV1}=require('../packages/max/sketch/PublicationContracts');
const {createControlledPublicationAdapter}=require('../packages/max/sketch/ControlledPublicationAdapter');
const {createControlledPublicationBrowserProbe}=require('../packages/max/sketch/ControlledPublicationBrowserProbe');
const {verifyControlledDeployment}=require('../packages/max/sketch/PublicationVerifier');
const chrome=process.env.SKETCH_TEST_CHROME_PATH;
const browserTest=chrome?test:test.skip;
const H='a'.repeat(64);
function page(other,title){return `<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>${title}</title><style>*{box-sizing:border-box}body{margin:0;background:#f4ede0;color:#183544;font-family:Arial}nav,main{padding:24px 5vw}nav{display:flex;justify-content:space-between;border-bottom:1px solid #bbb}h1{font:normal clamp(36px,7vw,80px) Georgia}form{display:flex;gap:10px;flex-wrap:wrap}input,button{padding:12px;border:1px solid #193642}button{background:#193642;color:white}a{color:#193642}</style></head><body><nav><strong>Northline</strong><a href="${other}">Explore ${other}</a></nav><main><h1>${title}</h1><p>Controlled destination browser verification.</p><form><label>Email <input type="email" value="test@example.com" required></label><button type="submit">Explore</button></form></main></body></html>`;}
browserTest('controlled destination is independently rendered and verified in Chromium',async()=>{
 const bytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:page('/about','A place for what is next')},{path:'/about',html:page('/','About Northline')}]}));
 const candidate=createSketchPublicationCandidateV1({candidateId:'candidate-browser',tenantId:'1',objectiveId:'objective-1',siteId:'site-1',operation:'publish',
  sourceRevisionId:'rev-1',sourceArtifactId:'source-1',sourceManifestHash:H,sourceContentHash:sha256(bytes),destinationId:'fixture-destination',
  environmentId:'isolated_test',routes:['/','/about'],expectedLiveDeploymentId:null,previousDeploymentId:null,
  proposedChanges:['Replace fixture site'],paigeMessageRefs:[{id:'copy-1',revision:'1',hash:H}],
  verificationPlan:{routes:['/','/about'],viewports:['desktop','tablet','mobile'],navigation:true,safeInteractions:true,assets:true,accessibility:true},knownRisks:[],unresolvedBlockers:[]});
 const adapter=createControlledPublicationAdapter({tenantId:'1',destinationId:'fixture-destination',environmentId:'isolated_test'});
 await adapter.stage(candidate,'stage-1',bytes);await adapter.activate(candidate,'stage-1','deployment-1');
 const screenshots=[];
 const probe=createControlledPublicationBrowserProbe({executablePath:chrome,launchArgs:['--no-sandbox','--disable-setuid-sandbox'],
  onScreenshot:async({route,viewport,png})=>{screenshots.push({route,viewport,sha256:sha256(png)});
   if(process.env.SKETCH_SCREENSHOT_DIR&&route==='/'&&viewport==='desktop')fs.writeFileSync(path.join(process.env.SKETCH_SCREENSHOT_DIR,'controlled-publication-desktop.png'),png);}});
 const result=await verifyControlledDeployment({inspector:adapter.inspector(),probe,candidate,deploymentId:'deployment-1'});
 assert.equal(result.state,'verified');assert.ok(Object.values(result.checks).every(Boolean));assert.equal(screenshots.length,6);
 assert.equal(new Set(screenshots.map(x=>x.viewport)).size,3);
 if(process.env.SKETCH_SCREENSHOT_DIR)fs.writeFileSync(path.join(process.env.SKETCH_SCREENSHOT_DIR,'browser-verification.json'),JSON.stringify({
  destinationId:candidate.destinationId,deploymentId:'deployment-1',candidateHash:candidate.candidateHash,
  sourceContentHash:candidate.sourceContentHash,evidenceHash:result.evidenceHash,checks:result.checks,screenshots},null,2)+'\n');
});
