'use strict';

const fs=require('node:fs');
const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[
  {path:'/',html:'<!doctype html><html lang="en"><head><title>Fixture studio</title></head><body><main><h1>Fixture studio</h1><a href="/about">About</a><button type="button" onclick="document.body.dataset.clicked=\'yes\'">Explore</button></main></body></html>'},
  {path:'/about',html:'<!doctype html><html lang="en"><head><title>About</title></head><body><main><h1>About</h1><a href="/">Home</a></main></body></html>'},
]}));
async function main(){
  if(process.env.SKETCH_TEST_OFFLINE_CONTAINER!=='1')throw new Error('Offline container required');
  const puppeteer=require('puppeteer');
  const {renderVerifiedBundle}=require('../../packages/max/sketch/BrowserRenderer');
  const {validateRenderProfileV1}=require('../../packages/max/sketch/RenderContracts');
  const profile=validateRenderProfileV1({schemaVersion:'sketch.render.profile.v1',profileId:'package5-fixture',
    allowedViewports:['desktop','tablet','mobile'],navigationTimeoutMs:10000,jobTimeoutMs:60000,
    maxSourceBytes:100000,maxPages:2,maxScreenshotBytes:5000000,fixtureOnly:true});
  const runtime={isolation:{mode:'isolated_offline_container',networkDisabled:true,filesystemReadOnly:true,noTenantSecrets:true},
    launchBrowser:()=>puppeteer.launch({headless:true,executablePath:process.env.SKETCH_TEST_CHROME_PATH,
      args:['--no-sandbox','--disable-setuid-sandbox','--disable-background-networking'],pipe:true})};
  const raw=await renderVerifiedBundle({sourceBytes,profile,runtime});
  fs.writeFileSync(process.argv[2],JSON.stringify({...raw,shots:raw.shots.map(x=>({...x,bytes:x.bytes.toString('base64')}))}));
}
if(require.main===module)main().catch(e=>{process.stderr.write(`${e.stack||e}\n`);process.exitCode=1;});
module.exports={sourceBytes};
