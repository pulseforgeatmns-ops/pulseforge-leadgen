const assert=require('node:assert/strict')
module.exports=async({dir,page,log,restart,records,password,checkCompany})=>{
 let origin=await restart()
 const deck='/api/v1/command-deck'
 const isDeck=r=>new URL(r.url()).pathname===deck
 const compare=async(tenant)=>{
  const m=await page.evaluate(async()=> (await (await fetch('/api/v1/command-deck')).json()).livingWorkspace)
  assert.equal(m?.tenantId,String(tenant))
  const src=Object.fromEntries(Object.entries(m.sources).map(([k,v])=>[k,v.status]))
  assert.deepEqual(src,{prospects:'available',objectives:'available',missions:'available',outcomes:'unavailable'})
  for(const r of records.filter(r=>r.client_id===tenant)){
   const id=[tenant,r.kind,r.id].join(':')
   const o=m.objects.find(x=>x.id===id)
   assert.equal(o?.title,r.title);assert.equal(o.lifecycle.status,r.state)
   const card=await page.$('.lw-object[data-object-id="'+id+'"]')
   assert.ok(card&&await card.isVisible(),id)
   const labels=await card.evaluate(e=>[e.querySelector('strong').innerText,e.querySelector('small').innerText])
   assert.deepEqual(labels,[r.title,r.state])
  }
  assert.ok(m.objects.every(x=>x.id.startsWith(tenant+':')))
  assert.match(await page.$eval('.lw-source-status',e=>e.innerText),/outcomes: unavailable/i)
 }
 const wait=()=>page.waitForResponse(isDeck,{timeout:12000})
 const shot=async name=>{
   log({name,path:new URL(page.url()).pathname,...await page.evaluate(()=>({
    controls:[...document.querySelectorAll('[data-pf-tenant-select]')].map(e=>[e.value,e.offsetWidth,[...e.options].map(o=>o.value)]),
    mode:document.body.dataset.lwMode,items:[...document.querySelectorAll('.lw-object')].map(e=>[e.dataset.objectId,e.offsetWidth,e.offsetHeight]),
    hidden:document.querySelector('#cdCanonicalLayer')?.hidden,detail:document.querySelector('.lw-detail')?.innerText,
    visible:document.body.innerText.slice(0,220)
   }))})
   if(new URL(page.url()).pathname==='/command-deck')await page.screenshot({path:dir+name+'.png'})
 }
 const login=async email=>{
  await page.goto(origin+'/login',{waitUntil:'domcontentloaded'})
  await page.type('#login-email',email);await page.type('#login-password',password)
  await Promise.all([page.waitForNavigation({waitUntil:'domcontentloaded'}),page.keyboard.press('Enter')])
  await page.waitForNetworkIdle({timeout:10000}).catch(()=>log({idle:false}))
 }
 page.on('console',m=>{if(m.text().startsWith('006V '))log({trace:m.text()})})
 await page.evaluateOnNewDocument(()=>{
   document.addEventListener('pulseforge:tenant-changed',e=>console.log('006V tenant '+e.detail.active_client_id))
   let last
   new MutationObserver(()=>{
     const ids=[...document.querySelectorAll('.lw-object')].map(n=>n.dataset.objectId).join(',')
     if(last!==ids){console.log('006V canvas '+ids);last=ids}
   }).observe(document,{childList:true,subtree:true})
 })
 const trace=await page.createCDPSession()
 await trace.send('Debugger.enable')
 await trace.send('Debugger.setBreakpointByUrl',{urlRegex:'deck-response-guard[.]js',lineNumber:7,condition:`(console.log('006V guard '+JSON.stringify({generation,currentGeneration,requestTenant,activeTenant,modelTenant,projectionTenant})),false)`})
 await login('runtime@example.test')
 await shot('initial')
 const request=async (path,body)=>page.evaluate(async(p,b)=>{
  const r=await fetch(p,b?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(b)}:{})
  const j=await r.json().catch(()=>null)
  return {status:r.status,tenant:j?.livingWorkspace?.tenantId||j?.active_client_id||j?.user?.client_id,redirect:r.redirected}
 },path,body)
 const select=async id=>{
  const done=wait()
  await page.select('#pfTenantSelect',String(id))
  const r=await done
  await page.waitForFunction(id=>document.querySelector('#pfTenantSelect')?.value===String(id),{},id)
  const actual=(await r.json()).livingWorkspace?.tenantId|| (await request("/api/clients")).tenant
  if(r.status()===200) await page.waitForSelector('.lw-object[data-object-id^="'+id+':"]',{visible:true,timeout:4000})
  log({selected:id,actual})
  assert.equal(String(actual),String(id))
 }
 const api=async()=>{
  for(const p of ['/api/v1/living-workspace/drafts','/api/v1/living-workspace/review']){
    const result=await request(p,{})
    log({p,result});assert.equal(result.status,404)
  }
 }
 const attempt=async (name,fn)=>{
  try{await fn();log({pass:name})}catch(e){log({failed:name,why:e.message.slice(0,150)})}
 }
 await attempt('draft routes',api)
 for(const [width,height] of [[1180,820],[1024,768],[900,700]]){
  await page.setViewport({width,height})
  await page.goto(origin+'/command-deck',{waitUntil:'networkidle2'})
  await page.waitForSelector('.lw-object',{visible:true,timeout:3000}).catch(()=>log({initialMissing:width}))
  await shot('explore-'+width)
  if(!await page.$('.lw-object')){
    await attempt('cold '+width,()=>compare(10))
    const disabled=await page.$eval('#lcRefresh',e=>e.disabled)
    log({disabled,width})
    if(disabled){await select(1);await select(10)}
    else {const response=wait();await page.click('#lcRefresh');await response}
    await page.waitForNetworkIdle()
    await page.$eval('#cdCanonicalLayer',e=>e.scrollIntoView({block:'start'}))
    await shot('refresh-'+width)
  }
  await attempt('compare '+width,()=>compare(10))
  await attempt('keyboard '+width,async()=>{
    const card='.lw-object[data-object-id^="10:strategic_objective:"]'
    await page.focus(card);assert.ok(await page.$eval(card,e=>e===document.activeElement))
    await page.keyboard.press('Enter')
    assert.equal(await page.$eval('.lw-object[aria-pressed=true]',e=>e.querySelector('strong').textContent),'Goal 10')
    await page.click('[data-lw-mode=focus]')
    await shot('focus-'+width)
    assert.equal(await page.$eval('.lw-detail h3',e=>e.innerText),'Goal 10')
    await page.click('[data-lw-mode=explore]')
    assert.equal(await page.$eval('.lw-object[aria-pressed=true]',e=>e.querySelector('strong').textContent),'Goal 10')
    await page.click('.lw-object[data-object-id^="10:prospect:"]')
    assert.equal(await page.$eval('.lw-detail h3',e=>e.innerText),'Person 10')
    await checkCompany(10, 'keyboard '+width)
    await shot('related-'+width)
  })
 }
 await page.setViewport({width:1180,height:820})
 await attempt('switch',async()=>{await select(1);await shot('other')
  assert.equal(await page.$('.lw-object[data-object-id^="10:"]'),null)
  await page.click('.lw-object[data-object-id^="1:prospect:"]')
  assert.equal(await page.$eval('.lw-detail h3',e=>e.innerText),'Person 1')
  await checkCompany(1, 'switch')
  await attempt('compare other',()=>compare(1));await select(10);await compare(10);await shot('back')
  assert.equal(await page.$('.lw-object[data-object-id^="1:"]'),null)
  await page.click('.lw-object[data-object-id^="10:prospect:"]')
  assert.equal(await page.$eval('.lw-detail h3',e=>e.innerText),'Person 10')})
 if(await page.$('.lw-object')){
 await attempt('response hold',async()=>{
  const cdp=await page.createCDPSession()
  await cdp.send('Network.enable')
  const pattern=origin+deck+'*'
  await cdp.send('Fetch.enable',{patterns:[{urlPattern:pattern,requestStage:'Response'}]})
  let notify
  const paused=new Promise((r,j)=>{const t=setTimeout(()=>j(Error('no response held')),12000);notify=e=>{clearTimeout(t);r(e)}})
  let first=true
  cdp.on('Fetch.requestPaused',async e=>{
    if(first){first=false;notify(e)}
    else await cdp.send('Fetch.continueResponse',{requestId:e.requestId})
  })
  const refresh=()=>page.click('#lcRefresh')
  try{
   log({refresh:'A'})
   await refresh()
   const held=await paused
   const {body,base64Encoded}=await cdp.send('Fetch.getResponseBody',{requestId:held.requestId})
   const model=JSON.parse(base64Encoded?Buffer.from(body,'base64').toString():body)
   log({held:model.livingWorkspace.tenantId,status:held.responseStatusCode})
   assert.equal(model.livingWorkspace.tenantId,'10')
   await select(1)
   await page.click('.lw-object[data-object-id^="1:prospect:"]')
   await shot('heldB')
   assert.ok(await page.$('.lw-object[data-object-id^="1:"]'))
   const finish=new Promise(resolve=>{
    for(const [event,state] of [['Network.loadingFinished','delivered'],['Network.loadingFailed','failed']]){
     cdp.on(event,e=>{if(e.requestId===held.networkId)resolve([state,e.canceled,e.errorText])})
    }
   })
   log({release:'A'})
   await cdp.send('Fetch.continueResponse',{requestId:held.requestId})
   const disposition=await Promise.race([finish,page.waitForNetworkIdle({timeout:5000}).then(()=>['unobserved'])])
   await page.waitForNetworkIdle()
   log({disposition})
   await shot('releasedB')
   assert.equal(disposition[0],'delivered')
   assert.equal(await page.$eval('.lw-detail h3',e=>e.innerText),'Person 1')
   await checkCompany(1, 'response hold')
   assert.equal(await page.$('.lw-object[data-object-id^="10:"]'),null)
   assert.ok(await page.$('.lw-object[data-object-id^="1:"]'))
  }finally{await cdp.send('Fetch.disable');await cdp.detach()}
 })
 await attempt('failed refresh',async()=>{
  const cdp=await page.createCDPSession()
  await cdp.send('Network.enable')
  await cdp.send('Fetch.enable',{patterns:[{urlPattern:origin+deck+'*',requestStage:'Response'}]})
  const failed=page.waitForRequest(r=>isDeck(r),{timeout:8000}).then(r=>new Promise(resolve=>page.on('requestfailed',q=>{if(q===r)resolve([new URL(r.url()).pathname,r.failure()?.errorText])})))
  cdp.once('Fetch.requestPaused',e=>cdp.send('Fetch.failRequest',{requestId:e.requestId,errorReason:'Failed'}))
  await page.click('#lcRefresh')
  const broken=await failed;log({broken});assert.equal(broken[0],deck);await page.waitForNetworkIdle()
  await cdp.send('Fetch.disable');await cdp.detach()
  await shot('failed')
  const retry=wait()
  await page.click('#lcRefresh')
  assert.equal((await retry).status(),200)
  await page.waitForNetworkIdle()
  await shot('recovered');await compare(1)
  await select(10)
 })
 }
 await attempt('tenant restart',async()=>{
   await select(1)
   origin=await restart()
   await page.goto(origin+'/command-deck',{waitUntil:'networkidle2'})
   await page.waitForSelector('.lw-object',{visible:true,timeout:3000}).catch(()=>log({restartMissing:true}));await shot('restart')
   const result=await request(deck)
   const session=await request('/api/clients');log({restart:result,session});assert.equal(String(session.tenant),'1')
 })
 await attempt('logout',async()=>{
   await page.goto(origin+'/logout',{waitUntil:'networkidle2'})
   const result=await request(deck);log({anonymous:result})
   assert.ok([401,403].includes(result.status))
 })
 await attempt('solo',async()=>{
   await login('solo@example.test')
   const a=await request('/api/me'),denied=await request('/api/clients/active',{client_id:1}),b=await request('/api/me')
   log({solo:[a,denied,b]})
   assert.equal(denied.status,403);assert.equal(String(a.tenant),'10');assert.equal(String(b.tenant),'10')
 })
}
