 // Extra assertions run in a separate process from the byte-identical B journey.
 function measure() {
   const get = s => document.querySelector(s);
   const box = n => {
     const {x,y,width,height} = n.getBoundingClientRect();
     const style = getComputedStyle(n);
     return {x,y,width,height,z:style.zIndex,overflow:[style.overflowX,style.overflowY],scroll:n.scrollTop};
   };
   const heading = s => {
     const n=get(s);
     if(!n) return null;
     const range=document.createRange();
     range.selectNodeContents(n);
     const r=range.getBoundingClientRect();
     const hits=[.1,.5,.9].map(x=>n.contains(document.elementFromPoint(r.left+r.width*x,r.top+r.height/2)));
     const clips=[];
     for(let p=n.parentElement;p;p=p.parentElement)
       if(getComputedStyle(p).overflow!=='visible') clips.push([p.id||p.className,box(p)]);
     return {text:n.textContent,hits,clips};
   };
   return {area:box(get('.work-area')),details:box(get('[data-panel-id=details]')),
     investigation:box(get('[data-panel-id=investigation]')),title:heading('.lw-detail h3'),
     source:heading('.lw-detail .lw-source'),investigationTitle:heading('.lw-investigation h2')};
 }
 const exposed = heading => heading && heading.hits.every(Boolean);
 const metrics = () => page.evaluate(measure);
 for(const name of ['10-focus','12-follow','13b-manual-focus','15-locked-reveal']){
   const m=shots.find(s=>s.name===name).visibility;
   check(name+' readable title',exposed(m.title),m);
   if(name!=='15-locked-reveal') check(name+' full work surface',
     m.area.height>=220 && Math.abs(m.area.height-m.details.height)<1 && Math.abs(m.area.width-m.details.width)<1,m);
 }
 const prefs=()=>page.evaluate(()=>Object.entries(localStorage).filter(([k])=>k.endsWith(':field.v1')));
 const original=await prefs();
 const tab='.panel-tabs button:nth-child(2)', other='.panel-tabs button:last-child';
 const scrollDown=()=>page.$eval('[data-panel-id=details] .panel-body',body=>{body.scrollTop=body.scrollHeight});
 await click(other);
 check('pointer Investigation',exposed((await metrics()).investigationTitle));
 await scrollDown();await key(tab);
 check('keyboard Details recovers heading',exposed((await metrics()).title));
 await key(other);
 check('keyboard Investigation',exposed((await metrics()).investigationTitle));
 await click(tab);
 check('pointer Details',exposed((await metrics()).title));
 await click('[data-lw-mode=focus]');
 for(const w of [width===900?1440:900,width]){
   await page.setViewport({width:w,height:w===900?700:900}); await frame();
   const m=await metrics();
   check('resize '+w,m.area.height>=220 && m.details.height===m.area.height && m.details.width===m.area.width && exposed(m.title),m);
 }
 await page.setViewport({width,height});await frame();
 check('long content scrolls independently',await page.$eval(details+' .panel-body',body=>{
   const extra=document.createElement('p');extra.textContent='Synthetic detail. '.repeat(2000);
   const y=window.scrollY;body.append(extra);body.scrollTop=body.scrollHeight;
   const grip=body.parentElement.querySelector('.grip'),r=grip.getBoundingClientRect();
   const ok=body.scrollTop>0 && y===window.scrollY && grip.contains(document.elementFromPoint(r.x+10,r.y+10));
   extra.remove();body.scrollTop=0;return ok;
 }));
 await click('[data-lw-mode=spatial]');await click('[data-lw-mode=explore]');
 const restored=await state('round trip');
 check('locked geometry and pins survive views',equal(original,await prefs())&&restored.locked&&equal(restored.panels,av.panels));
 async function request(panel,expected) {
   const before=(await receipts()).length, response=detect(page,asked);
   await submit('Reveal pinned '+panel+' in Explore.');
   const result=await (await response).json();await ready(page);await frame();
   const matches=(await receipts()).slice(before);
   check('Max '+panel+' '+expected,result.uiAction?.targetId===(panel==='Details'?first:second)
     && (expected? matches.length===1 && matches[0].requestGeneration===result.uiAction.requestGeneration &&
       exposed((await metrics())[panel==='Details'?'title':'investigationTitle'])
       : !matches.length && (await thread()).includes('Workspace navigation could not be confirmed.')));
 }
 await request('Investigation',true);
 await scrollDown();await request('Details',true);
 check('no layout writes on Max reveal',equal(original,await prefs()));
 await click('#cdWorkspaceLock');
 await key('[aria-label="Minimize details panel"]');
 await request('Details',false);
 check('no implicit restore',!await visible(details));
 await key(tab);
 check('manual restoration',await visible(details));
 await click('#cdWorkspaceLock');
 await key(tab);
 // Inject presentation faults only between the real consumption and matching calls.
 const results=await page.evaluate(({first,second,company})=>{
   const deck=window.SpatialDeck, results=[];
   let requestGeneration=1000;
   function begin(extra={}) {
     const a={type:'reveal_canonical_object',tenantId:'1',actorId:'73',conversationId:'probe',requestGeneration:++requestGeneration,
       sessionGeneration:88,targetId:first,mode:'explore',panelId:'details',...extra};
     if(!deck.bindCanonicalNavigationIdentity(a))throw Error('probe binding');
     return [a,deck.consumeCanonicalNavigation(a)];
   }
   const el=s=>document.querySelector(s);
   const match=(a,r)=>deck.matchCanonicalNavigationReceipt(a,r);
   function probe(name,mutate,extra={},positive=false){
     const [a,r]=begin(extra);
     const undo=mutate();
     const accepted=match(a,r);
     undo?.();
     results.push([name,!!r && accepted===positive]);
   }
   const panel='[data-panel-id=details]', title='.lw-detail h3';
   function style(name,sel,css,extra){
     probe(name,()=>{const n=el(sel),old=n.style.cssText;n.style.cssText+=';'+css;return ()=>{n.style.cssText=old}},extra);
   }
   style('collapsed work area','.work-area','flex:none;height:0');
   style('zero width',panel,'width:0 !important');
   style('clipped ancestor',panel+' .panel-body','clip-path:inset(100%)');
   style('covered by other panel',panel,'z-index:1 !important');
   style('transparent ancestor',panel,'opacity:0');
   style('hidden title',title,'visibility:hidden');
   style('offscreen',panel,'transform:translateX(-200vw)');
   style('only border',panel+' .panel-body','opacity:0');
   style('only breadcrumb','.lw-detail','visibility:hidden');
   style('unreadable content','.lw-state','opacity:0');
   style('layout changed',panel,'transform:translateX(3px)');
   style('unusable mode','.work-area','visibility:hidden',{presentationOnly:true,panelId:undefined});
   probe('detached',()=>{const n=el(title),p=n.parentElement,next=n.nextSibling;n.remove();return ()=>p.insertBefore(n,next)});
   probe('replaced',()=>{const n=el(title);n.replaceWith(n.cloneNode(true))});
   probe('different title',()=>{el(title).textContent='Other record'});
   probe('changed pin identity',()=>{el(panel).dataset.recordId=second});
   probe('company anchor changed',()=>{el(panel).dataset.recordId=second},{targetId:company,anchorId:first,panelId:undefined,mode:'focus'});
   probe('company title changed',()=>{el(title).textContent='Other company'},{targetId:company,anchorId:first,panelId:undefined,mode:'focus'});
   probe('newer binding',()=>{begin()});
   probe('selection changed',()=>{el('[data-lens=objectives]').click();el('.objective-open').click()});
   probe('ordinary overlap and small scroll',()=>{el(panel+' .panel-body').scrollTop=3}, {},true);
   for(const delta of [{tenantId:'10'},{actorId:'74'},{sessionGeneration:1},{conversationId:'old'},{requestGeneration:1},{panelId:'investigation'}]){
     const [a,r]=begin();results.push(['mismatch '+Object.keys(delta)[0],!!r && !match({...a,...delta},r)]);
   }
   const [a,r]=begin();
   results.push(['one-use',!!r&&!match(a,{...r})&&match(a,r)&&!match(a,r)&&!deck.consumeCanonicalNavigation(a)]);
   for (const [name,change] of [['wrong panel',{targetId:second}],['wrong company',{targetId:company+'9',anchorId:first}],
      ['wrong prospect',{targetId:company,anchorId:second}]]){
     results.push([name,!begin(change)[1]]);
   }
   return results;
 },{first,second,company});
 for(const [name,ok] of results)check(name,ok);
 await snap('controls');
 await f.verify('final');
 await b.close();closed=true;
 await f.stop();await snap('shutdown');
 check('no DDL or browser errors',!errors.length&&!f.readTrace().some(q=>q.ddl),errors);
 assert.deepEqual(issues.map(i=>i.name),[]);
});
