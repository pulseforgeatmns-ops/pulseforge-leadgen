'use strict';

const { VIEWPORTS } = require('./RenderContracts');
const { sha256 } = require('./ArtifactManifest');
const { parseRenderSource } = require('./RenderSource');
const RENDERER_VERSION='sketch-renderer-1';
function blocked(code) { const e=new Error(code); e.code=code; return e; }
function assertIsolation(runtime) {
  const isolation=runtime && runtime.isolation;
  if (!isolation || isolation.mode!=='isolated_offline_container' || isolation.networkDisabled!==true
    || isolation.filesystemReadOnly!==true || isolation.noTenantSecrets!==true
    || typeof runtime.launchBrowser!=='function') throw blocked('sketch_render_isolation_unverified');
}
function finding(viewport,route,criterion,verdict,detail,simulated=false) { return {viewport,route,criterion,verdict,detail:String(detail).slice(0,1000),simulated}; }

async function inspectPage(page, viewport, route, knownRoutes) {
  const facts=await page.evaluate(() => {
    const links=[...document.querySelectorAll('a[href]')].map(a=>a.getAttribute('href'));
    const images=[...document.images].map(i=>({src:i.getAttribute('src'),broken:!i.complete || i.naturalWidth===0,alt:i.getAttribute('alt')}));
    const forms=[...document.forms].map(f=>({valid:f.checkValidity(),inputs:[...f.querySelectorAll('input,select,textarea')].map(i=>({labelled:!!(i.labels?.length || i.getAttribute('aria-label') || i.getAttribute('aria-labelledby'))}))}));
    const buttons=[...document.querySelectorAll('button,[role="button"]')].map(b=>({named:!!(b.textContent.trim() || b.getAttribute('aria-label') || b.getAttribute('aria-labelledby'))}));
    const clipped=[...document.querySelectorAll('main,section,article,nav,form,img,button,input')].filter(e=>{
      const style=getComputedStyle(e);if(style.display==='none'||style.visibility==='hidden')return false;
      const r=e.getBoundingClientRect();return r.width>0&&(r.left < -2 || r.right > innerWidth+2);
    }).length;
    return { links,images,forms,buttons,lang:document.documentElement.lang,heading:!!document.querySelector('h1'),
      overflow:document.documentElement.scrollWidth>document.documentElement.clientWidth+2,clipped,
      title:document.title,focusables:document.querySelectorAll('a[href],button,input,select,textarea,[tabindex]:not([tabindex="-1"])').length };
  });
  const out=[];
  const internal=facts.links.filter(x=>x && (x.startsWith('/') || x.startsWith('#')));
  const invalid=internal.filter(x=>x.startsWith('/') && !knownRoutes.has(x.split('#')[0].split('?')[0]));
  const external=facts.links.filter(x=>x && /^(https?:|file:|javascript:)/i.test(x));
  out.push(finding(viewport,route,'internal_navigation',invalid.length?'fail':'pass',invalid.length?`${invalid.length} unresolved internal links`:'Internal link targets resolve'));
  out.push(finding(viewport,route,'external_navigation',external.length?'indeterminate':'pass',external.length?`${external.length} external links were not followed`:'No external links'));
  out.push(finding(viewport,route,'broken_assets',facts.images.some(x=>x.broken)?'fail':'pass',`${facts.images.filter(x=>x.broken).length} broken images`));
  out.push(finding(viewport,route,'responsive_overflow',facts.overflow?'fail':'pass',facts.overflow?'Horizontal overflow detected':'No horizontal overflow detected'));
  out.push(finding(viewport,route,'responsive_clipping',facts.clipped?'fail':'pass',`${facts.clipped} visible controls or content blocks clipped horizontally`));
  const validation=await page.evaluate(()=>{
    let tested=0,rejected=0;
    for(const form of document.forms) {
      const input=form.querySelector('input[required],input[type="email"],input[pattern],textarea[required]');
      if(!input) continue;
      const prior=input.value; input.value=''; tested++;
      if(!form.checkValidity()) rejected++;
      input.value=prior;
    }
    return {tested,rejected};
  });
  out.push(finding(viewport,route,'form_validation',validation.tested?(validation.rejected===validation.tested?'pass':'fail'):'indeterminate',
    `${validation.rejected}/${validation.tested} constrained forms rejected invalid input`,true));
  out.push(finding(viewport,route,'form_submission','indeterminate','External submission was blocked; no live endpoint was contacted',true));
  const interaction=await page.evaluate(()=>{
    const buttons=[...document.querySelectorAll('button[type="button"],button:not([type])')].filter(b=>!b.closest('form')).slice(0,20);
    let changed=0,errors=0;
    for(const button of buttons) {
      const before=document.body.outerHTML;
      try { button.click(); if(document.body.outerHTML!==before) changed++; } catch { errors++; }
    }
    return {tested:buttons.length,changed,errors};
  });
  out.push(finding(viewport,route,'interactive_components',interaction.errors?'fail':interaction.tested&&interaction.changed===interaction.tested?'pass':'indeterminate',
    `${interaction.changed}/${interaction.tested} safe button interactions produced an observable change; ${interaction.errors} errors`));
  out.push(finding(viewport,route,'accessibility_semantics',facts.lang && facts.heading && facts.images.every(x=>x.alt!==null)
    && facts.forms.every(x=>x.inputs.every(y=>y.labelled)) && facts.buttons.every(x=>x.named)?'pass':'fail','Checked language, H1, image alternatives, input labels and button names'));
  // Real keyboard action, never infer focus from element presence alone.
  await page.keyboard.press('Tab');
  const focused=await page.evaluate(()=>document.activeElement!==document.body && document.activeElement!==document.documentElement);
  out.push(finding(viewport,route,'keyboard_focus',facts.focusables?(focused?'pass':'fail'):'indeterminate',facts.focusables?(focused?'Tab reached a focusable element':'Tab did not move focus'):'No focusable element'));
  // Trigger only locally valid forms; capture-phase interceptor cancels default
  // submission and every network request is separately denied.
  await page.evaluate(()=>{ for(const form of document.forms) if(form.checkValidity()) form.requestSubmit(); });
  return out;
}

/** The caller supplies a trusted browser launcher from an independently isolated offline runtime. */
async function renderVerifiedBundle({ sourceBytes, profile, runtime, signal }) {
  assertIsolation(runtime);
  if (signal?.aborted) throw blocked('sketch_render_cancelled');
  const pages=parseRenderSource(sourceBytes,profile);
  let browser,context,page,timer,closed=false,abortHandler;
  const shots=[],findings=[];
  let networkBlockedCount=0,formsSimulated=0;
  const startedAt=new Date().toISOString();
  const deadline=new Promise((_,reject)=>{timer=setTimeout(()=>reject(blocked('sketch_render_timeout')),profile.jobTimeoutMs);});
  const abort=new Promise((_,reject)=>{ if(signal) { abortHandler=()=>reject(blocked('sketch_render_cancelled')); signal.addEventListener('abort',abortHandler,{once:true}); } });
  async function work() {
    const launched=await runtime.launchBrowser();
    if(closed) { await launched.close().catch(()=>{}); throw blocked('sketch_render_timeout'); }
    browser=launched;
    context=await browser.createBrowserContext();
    page=await context.newPage();
    await page.setRequestInterception(true);
    page.on('request',request=>{
      try {
        const url=new URL(request.url());
        if (url.origin==='http://sketch.invalid' && request.method()==='GET') {
          const html=pages.get(url.pathname);
          if (html !== undefined) return request.respond({status:200,contentType:'text/html; charset=utf-8',body:html});
          return request.respond({status:404,body:''});
        }
      } catch { /* Non-URL schemes are denied too. */ }
      networkBlockedCount++;
      return request.abort('blockedbyclient');
    });
    await page.evaluateOnNewDocument(()=>{
      document.addEventListener('submit',e=>{e.preventDefault();window.__sketchSimulatedForms=(window.__sketchSimulatedForms||0)+1;},true);
    });
    page.setDefaultNavigationTimeout(profile.navigationTimeoutMs);
    const browserVersion=(await browser.version()).replace(/[^A-Za-z0-9._:-]/g,'.');
    for (const viewport of profile.allowedViewports) {
      if (signal?.aborted) throw blocked('sketch_render_cancelled');
      await page.setViewport({...VIEWPORTS[viewport],deviceScaleFactor:1});
      for(const route of pages.keys()) {
        const consoleErrors=[];
        const onConsole=m=>{if(m.type()==='error')consoleErrors.push(m.text().slice(0,500));};
        const onPageError=e=>consoleErrors.push(String(e.message).slice(0,500));
        page.on('console',onConsole); page.on('pageerror',onPageError);
        try {
          await page.goto(`http://sketch.invalid${route}`,{waitUntil:'load',timeout:profile.navigationTimeoutMs});
          const checks=await inspectPage(page,viewport,route,pages);
          findings.push(...checks);
          findings.push(finding(viewport,route,'javascript_errors',consoleErrors.length?'fail':'pass',consoleErrors.length?`${consoleErrors.length} console or JavaScript errors`:'No console or JavaScript errors'));
          formsSimulated+=await page.evaluate(()=>window.__sketchSimulatedForms||0);
          if(route==='/') {
            const png=Buffer.from(await page.screenshot({type:'png',fullPage:true}));
            if(png.length>profile.maxScreenshotBytes) throw blocked('sketch_render_screenshot_limit');
            shots.push({viewport,bytes:png,sha256:sha256(png),width:VIEWPORTS[viewport].width,height:VIEWPORTS[viewport].height});
          }
        } finally {page.off('console',onConsole);page.off('pageerror',onPageError);}
      }
    }
    return {shots,findings,networkBlockedCount,formsSimulated,browserVersion,rendererVersion:RENDERER_VERSION,startedAt,completedAt:new Date().toISOString()};
  }
  try { return await Promise.race([work(),deadline,abort]); }
  catch(e) { e.partial={shots,findings,networkBlockedCount,formsSimulated,startedAt,completedAt:new Date().toISOString()}; throw e; }
  finally { closed=true; clearTimeout(timer); if(signal&&abortHandler)signal.removeEventListener('abort',abortHandler);
    await page?.close().catch(()=>{}); await context?.close().catch(()=>{}); await browser?.close().catch(()=>{}); }
}
module.exports={RENDERER_VERSION,renderVerifiedBundle,assertIsolation};
