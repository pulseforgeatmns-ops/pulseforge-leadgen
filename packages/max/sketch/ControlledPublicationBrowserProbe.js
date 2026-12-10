'use strict';

/** Browser probe for the isolated in-memory destination only. No network access. */
const puppeteer=require('puppeteer');
const {parseRenderSource}=require('./RenderSource');
const {sha256}=require('./ArtifactManifest');
const SIZES={desktop:[1440,900],tablet:[768,1024],mobile:[390,844]};
function createControlledPublicationBrowserProbe({executablePath,launchArgs=[],onScreenshot=null}={}) {
  if (!executablePath) throw Error('sketch_probe_browser_required');
  return Object.freeze({async inspect({candidate,deployment}) {
    if (!deployment || deployment.tenantId!==candidate.tenantId || deployment.destinationId!==candidate.destinationId
        || deployment.environmentId!=='isolated_test' || !deployment.sourceBundle) throw Error('sketch_probe_destination_forbidden');
    const bytes=Buffer.from(deployment.sourceBundle,'utf8');
    if (sha256(bytes)!==candidate.sourceContentHash) throw Error('sketch_probe_source_integrity');
    const pages=parseRenderSource(bytes,{maxSourceBytes:2_000_000,maxPages:20});
    const browser=await puppeteer.launch({headless:true,executablePath,args:[...launchArgs,'--disable-background-networking'],pipe:true});
    const screenshotHashes=[],routes=[],viewports=new Set(),results=[];
    try {
      for(const route of candidate.routes) {
        if(!pages.has(route)) continue;
        routes.push(route);
        for(const [viewport,[width,height]] of Object.entries(SIZES)) {
          const page=await browser.newPage();
          try {
            await page.setViewport({width,height,deviceScaleFactor:1});
            await page.setRequestInterception(true);
            page.on('request',request=>request.abort('blockedbyclient'));
            const errors=[];page.on('pageerror',error=>errors.push(error.message));
            await page.setContent(pages.get(route),{waitUntil:'load',timeout:5000});
            const checks=await page.evaluate((allowedRoutes)=>{
              const links=[...document.querySelectorAll('a[href]')].map(x=>x.getAttribute('href'));
              const internal=links.every(href=>href.startsWith('/')&&allowedRoutes.includes(href));
              const assets=[...document.images].every(img=>img.complete&&img.naturalWidth>0&&img.hasAttribute('alt'));
              const labeled=[...document.querySelectorAll('input,textarea,select')].every(el=>el.labels?.length||el.getAttribute('aria-label'));
              const form=document.querySelector('form');
              let simulated=false,validation=true;
              if(form){form.addEventListener('submit',event=>{event.preventDefault();simulated=true;});
                const required=form.querySelector('[required]');if(required){const prior=required.value;required.value='';validation=!form.checkValidity();required.value=prior;}
                if(form.checkValidity())form.requestSubmit();}
              const focusable=document.querySelector('a[href],button,input,textarea,select');if(focusable)focusable.focus();
              return {internal,assets,labeled,hasMain:!!document.querySelector('main,[role="main"]'),
                hasHeading:!!document.querySelector('h1'),focus:!focusable||document.activeElement===focusable,
                overflow:document.documentElement.scrollWidth>innerWidth,simulated,validation,hasForm:!!form};
            },candidate.routes);
            const png=await page.screenshot({type:'png',fullPage:true});
            if (onScreenshot) await onScreenshot({route,viewport,png});
            screenshotHashes.push(sha256(png));viewports.add(viewport);
            results.push({route,viewport,...checks,errors:errors.length});
          } finally {await page.close();}
        }
      }
    } finally {await browser.close();}
    const all=predicate=>results.length>0&&results.every(predicate);
    return Object.freeze({deploymentId:deployment.deploymentId,sourceContentHash:candidate.sourceContentHash,
      routes,viewports:[...viewports],screenshotHashes,
      navigation:all(x=>x.internal&&x.errors===0)?'pass':'fail',
      safeInteractions:all(x=>x.hasForm&&x.simulated&&x.validation)?'pass':'indeterminate',
      assets:all(x=>x.assets)?'pass':'fail',
      accessibility:all(x=>x.labeled&&x.hasMain&&x.hasHeading&&x.focus)?'pass':'fail',
      responsive:all(x=>!x.overflow)?'pass':'fail',results});
  }});
}
module.exports={createControlledPublicationBrowserProbe};
