'use strict';
(function(){
  const $=id=>document.getElementById(id);
  if(!$('sketchStudio'))return;
  let identity=null, shell=null, selection=null, view=null, generation=0, pending=null, findingRef=null, collaborationAvailable=false;
  let lastKey=null;
  let snapshotVersion=0, snapshotQueue=Promise.resolve(), eventTimer=null, eventCursor=0;
  const VIEWS=new Set(['desktop','tablet','mobile']);
  const ID=/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
  function text(id,value){$(id).textContent=String(value??'');}
  function key(suffix){return `pulseforge.sketch.studio.${identity.tenantId}.${identity.objectiveId}.${identity.siteId}.${suffix}`;}
  function saved(suffix){try{return JSON.parse(sessionStorage.getItem(key(suffix)));}catch{return null;}}
  function save(suffix,value){try{sessionStorage.setItem(key(suffix),JSON.stringify(value));}catch{}}
  function clear(suffix){try{sessionStorage.removeItem(key(suffix));}catch{}}
  function validLocal(s){return s&&s.schemaVersion==='sketch.canvas.selection.v1'&&s.tenantId===identity.tenantId
    &&s.objectiveId===identity.objectiveId&&s.siteId===identity.siteId&&(!s.revisionId||ID.test(s.revisionId))
    &&(!s.comparedRevisionId||ID.test(s.comparedRevisionId))&&VIEWS.has(s.viewport)
    &&typeof s.pagePath==='string'&&/^\/(?:[A-Za-z0-9_-]+\/)*[A-Za-z0-9_-]*$/.test(s.pagePath)
    &&['fit','actual'].includes(s.scaleMode);}
  function defaultSelection(){const previous=saved('selection');if(validLocal(previous))return previous;
    return {schemaVersion:'sketch.canvas.selection.v1',tenantId:identity.tenantId,objectiveId:identity.objectiveId,
      siteId:identity.siteId,revisionId:identity.revisionId||shell.snapshot?.selectedRevisionId||shell.currentRevisionId||null,
      comparedRevisionId:shell.snapshot?.comparedRevisionId||null,viewport:shell.snapshot?.viewport||'desktop',pagePath:'/',scaleMode:'fit'};}
  function params(extra={}){const p=new URLSearchParams({objectiveId:selection.objectiveId,siteId:selection.siteId,
    viewport:selection.viewport,pagePath:selection.pagePath,scaleMode:selection.scaleMode,...extra});
    if(selection.revisionId)p.set('revisionId',selection.revisionId);if(selection.comparedRevisionId)p.set('comparedRevisionId',selection.comparedRevisionId);return p;}
  function choose(id,options,selected){const node=$(id);node.replaceChildren();for(const [value,label] of options){const option=new Option(label,value);node.add(option);}node.value=selected||'';}
  function status(message){text('skTurnStatus',message);}
  function section(title){const s=document.createElement('section'),h=document.createElement('h4');h.textContent=title;s.append(h);$('skInspectorSections').append(s);return s;}
  function paragraph(parent,content){const p=document.createElement('p');p.textContent=content;parent.append(p);return p;}
  function list(parent,lines){const ul=document.createElement('ul');for(const line of lines){const li=document.createElement('li');li.textContent=line;ul.append(li);}parent.append(ul);}
  function drawInspector(){const host=$('skInspectorSections');host.replaceChildren();if(!view){paragraph(section('Evidence'),'Verified design details are unavailable.');return;}
    const selected=view.selected;
    const direction=section('Creative direction');paragraph(direction,selected?.creative?.brief?.visualDirection||'No verified creative brief attached.');
    const system=section('Design system');list(system,selected?.creative?.designSystem?.tokens?.map(t=>`${t.name}: ${t.value}`)||['No verified design-system properties attached.']);
    const history=section('Version history');for(const item of view.history){const b=document.createElement('button');b.type='button';b.textContent=`${item.revisionId} · ${item.state}`;
      b.setAttribute('aria-label',`Display revision ${item.revisionId}`);b.addEventListener('click',()=>change({revisionId:item.revisionId,comparedRevisionId:null,pagePath:'/'}));history.append(b);}
    const changes=section('Changes between revisions');paragraph(changes,view.changed===null?'Choose a second revision to compare.':view.changed?'The artifact hashes differ. Review both rendered versions.':'The artifact hashes match.');
    if(view.comparison?.changedViews?.length)list(changes,view.comparison.changedViews.map(x=>`${x.viewport} ${x.pagePath}: screenshot differs; changed regions are not localized.`));
    if(view.comparison?.evaluationChanges?.length)list(changes,view.comparison.evaluationChanges.map(x=>`${x.viewport} ${x.pagePath} ${x.criterion.replaceAll('_',' ')}: ${x.from} → ${x.to}`));
    if(selected?.creative?.implementation?.changedDecisionIds?.length)list(changes,selected.creative.implementation.changedDecisionIds.map(x=>`Changed design decision: ${x}`));
    const critique=section('Creative critique');paragraph(critique,selected?.creative?.critique?.overallState||'No verified critique attached.');
    if(selected?.creative?.critique?.findings?.length)list(critique,selected.creative.critique.findings.slice(0,8).map(x=>`${x.classification.replaceAll('_',' ')}: ${x.explanation}`));
    const findings=section('Function and accessibility');const findingsList=selected?.render?.findings||[];
    if(!findingsList.length)paragraph(findings,'No verified findings attached.');
    for(let i=0;i<findingsList.length;i++){const item=findingsList[i],b=document.createElement('button');b.type='button';
      b.className=`sk-finding-${item.verdict}`;b.textContent=`${item.verdict}: ${item.criterion.replaceAll('_',' ')} · ${item.viewport}`;
      b.title=item.detail;b.addEventListener('click',()=>{findingRef=`finding:${i}`;if(selected.pages.includes(item.route))change({viewport:item.viewport,pagePath:item.route});});findings.append(b);}
    const evidence=section('Evidence and unresolved issues');paragraph(evidence,selected?.render?
      `${selected.render.status} browser evidence · ${selected.render.screenshots.length} captured viewport(s) · ${selected.revisionHash.slice(0,12)}…`:
      'Rendered evidence is missing or has not been verified.');
    paragraph(evidence,view.publicationReview?.verified?'Live publication independently verified for this exact revision.':
      selected?.publicationState==='receipt_unverified'?'A publication receipt exists; live publication has not been verified.':'This revision is not verified as published.');
    if(view.publicationReview){const review=section('Publication');
      paragraph(review,`${view.publicationReview.label}${view.publicationReview.deploymentId?` · ${view.publicationReview.deploymentId}`:''}`);
      if(!view.publicationReview.verified)paragraph(review,'Publication remains unverified. Review the governed evidence before taking any further action.');}
    const unresolved=findingsList.filter(f=>f.verdict!=='pass');if(unresolved.length)list(evidence,unresolved.slice(0,8).map(f=>`${f.criterion.replaceAll('_',' ')}: ${f.detail}`));
    for(const artifact of selected?.artifacts||[]){const b=document.createElement('button');b.type='button';b.textContent=`${artifact.kind.replaceAll('_',' ')} · ${artifact.manifestHash.slice(0,8)}`;
      b.setAttribute('aria-label',`Open ${artifact.kind.replaceAll('_',' ')} artifact ${artifact.artifactId}`);
      b.addEventListener('click',()=>window.PulseforgeSketchStudio?.open({schemaVersion:'sketch.studio.open.v1',
        tenantId:identity.tenantId,objectiveId:identity.objectiveId,siteId:identity.siteId,
        revisionId:selected.revisionId,artifactId:artifact.artifactId,entry:'objective_artifact'}));evidence.append(b);}
  }
  function screenshotUrl(revisionId,shot){const p=params({revisionId,comparedRevisionId:'',artifactId:shot.artifactId,sha256:shot.sha256});p.delete('comparedRevisionId');return `/api/v1/sketch/studio/screenshot?${p}`;}
  function panel(prefix,revision){const image=$(`${prefix}Image`),missing=$(`${prefix}Missing`);
    text(`${prefix}Label`,revision?`${revision.revisionId} · ${revision.state}`:'No revision');text(`${prefix}Hash`,revision?revision.revisionHash.slice(0,12):'');
    $(`${prefix}Hash`).title=revision?.revisionHash||'';
    $(`${prefix}Hash`).setAttribute('aria-label',revision?`Full revision hash ${revision.revisionHash}`:'No revision hash');
    const shot=selection.pagePath==='/'?revision?.render?.screenshots.find(s=>s.viewport===selection.viewport):null;
    image.alt=revision?`Verified ${selection.viewport} browser screenshot of ${revision.revisionId}, ${selection.pagePath} (${revision.state})`:'No selected revision screenshot';
    image.hidden=true;image.removeAttribute('src');missing.hidden=false;
    missing.textContent=!revision?'No revision selected.':!revision.pages.includes(selection.pagePath)?'This page is missing from the revision.':!shot?'No verified screenshot for this page and viewport.':'Loading verified screenshot…';
    if(shot){const expected=shot.sha256;image.onload=()=>{if(image.dataset.sha256===expected){image.hidden=false;missing.hidden=true;}};
      image.onerror=()=>{image.hidden=true;missing.hidden=false;missing.textContent='Screenshot unavailable or integrity check failed.';};
      image.dataset.sha256=expected;image.src=screenshotUrl(revision.revisionId,shot);}
  }
  function draw(){if(!view)return;
    const compact=window.matchMedia('(max-width: 760px)').matches;
    const versions=view.history.map(r=>[r.revisionId,compact?r.revisionId:`${r.revisionId} · ${r.state}`]);
    choose('skRevisionSelect',versions,selection.revisionId);
    choose('skCompareSelect',[['','Off'],...versions.filter(r=>r[0]!==selection.revisionId)],selection.comparedRevisionId);
    const pages=view.selected?.pages||['/'];choose('skPageSelect',pages.map(p=>[p,p==='/'?'Home':p]),selection.pagePath);
    for(const button of document.querySelectorAll('[data-sk-viewport]'))button.setAttribute('aria-pressed',String(button.dataset.skViewport===selection.viewport));
    text('skScaleToggle',selection.scaleMode==='fit'?'Fit':'Actual size');text('skViewport',`${selection.viewport.toUpperCase()} VIEW`);
    text('skRevision',selection.revisionId?`Revision ${selection.revisionId} · ${view.selected?.state||'draft'}`:'No revision selected');
    text('skDetailRevision',selection.revisionId||'No revision');
    const hasRevision=Boolean(view.selected);$('skCanvasControls').hidden=!hasRevision;$('skEmptyStage').hidden=hasRevision;$('skPreviewArea').hidden=!hasRevision;
    $('skPreviewArea').dataset.compare=String(Boolean(view.compared));$('skPreviewArea').dataset.scale=selection.scaleMode;
    $('skSwipeHint').hidden=!view.compared||!compact;
    $('skComparePanel').hidden=!view.compared;
    panel('skPrimary',view.selected);if(view.compared)panel('skCompare',view.compared);
    text('skCanvasNote',view.currentRevisionId&&view.currentRevisionId!==selection.revisionId?
      `A newer revision ${view.currentRevisionId} is available. Your current view is preserved. Interactive preview unavailable.`:
      'Verified screenshots only. Interactive preview unavailable.');
    drawInspector();
  }
  async function load(){if(!identity||!selection)return;const token=++generation;const p=params();
    try{const response=await fetch(`/api/v1/sketch/studio/canvas?${p}`,{credentials:'same-origin',cache:'no-store'});
      if(token!==generation)return;
      if(response.status===401||response.status===403||response.status===404){status('Access to this design is unavailable.');view=null;drawInspector();return;}
      if(!response.ok)throw Error('unavailable');const data=await response.json();if(token!==generation||!identity)return;
      if(data.schemaVersion!=='sketch.canvas.view.v1'||data.selection?.tenantId!==identity.tenantId||data.selection?.objectiveId!==identity.objectiveId||data.selection?.siteId!==identity.siteId
        ||data.selection?.revisionId!==selection.revisionId||data.selection?.comparedRevisionId!==selection.comparedRevisionId
        ||data.selection?.viewport!==selection.viewport||data.selection?.pagePath!==selection.pagePath)throw Error('context mismatch');
      collaborationAvailable=response.headers.get('X-Sketch-Max-Turn-Available')==='true';
      $('skTurnSend').disabled=!collaborationAvailable;
      view=data;draw();status(collaborationAvailable?'Describe a change in plain language.':'Max requests are unavailable here. Continue in Max.');}
    catch{if(token!==generation)return;view=null;collaborationAvailable=false;$('skTurnSend').disabled=true;$('skCanvasControls').hidden=true;$('skPreviewArea').hidden=true;$('skEmptyStage').hidden=false;
      text('skStageEyebrow','EVIDENCE UNAVAILABLE');text('skStageTitle','Your design is safe.');text('skStageDescription','Verified canvas evidence is unavailable in this workspace.');drawInspector();status('Design requests are unavailable until evidence is verified.');}
  }
  function change(patch){if(!identity||!selection)return;selection={...selection,...patch};
    if(Object.hasOwn(patch,'revisionId'))findingRef=null;
    if(selection.comparedRevisionId===selection.revisionId)selection.comparedRevisionId=null;
    save('selection',selection);load();persistSnapshot();}
  function persistSnapshot(){if(!identity||!selection)return;
    const body={selection:{...selection},version:snapshotVersion,inspectorOpen:!$('skInspector').hidden};
    snapshotQueue=snapshotQueue.then(async()=>{
      if(!identity||body.selection.tenantId!==identity.tenantId||body.selection.siteId!==identity.siteId)return;
      body.version=snapshotVersion;
      const response=await fetch('/api/v1/sketch/studio/snapshot',{method:'POST',credentials:'same-origin',cache:'no-store',
        headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
      if(response.ok){const next=await response.json();if(Number.isSafeInteger(next.version))snapshotVersion=next.version;}
    }).catch(()=>{});
  }
  async function pollEvents(){if(!identity)return;const current=identity;
    try{const p=new URLSearchParams({objectiveId:current.objectiveId,siteId:current.siteId,cursor:String(eventCursor)});
      const response=await fetch(`/api/v1/sketch/studio/events?${p}`,{credentials:'same-origin',cache:'no-store'});
      if(!response.ok)return;const data=await response.json();if(!identity||identity.siteId!==current.siteId||data.schemaVersion!=='sketch.studio.events.v1')return;
      if(Number.isSafeInteger(data.cursor)&&data.cursor>=eventCursor)eventCursor=data.cursor;
      if(data.events?.length)window.PulseforgeSketchStudio?.refresh?.();
    }catch{}
  }
  document.addEventListener('pulseforge:sketch-shell-ready',event=>{const next=event.detail.intent,cacheKey=`${next.tenantId}:${next.objectiveId}:${next.siteId}`;
    identity=next;shell=event.detail.shell;if(lastKey!==cacheKey){selection=defaultSelection();lastKey=cacheKey;findingRef=null;
      snapshotVersion=shell.snapshot?.version||0;eventCursor=saved('cursor')||0;
      $('skTurnInput').value=saved('draft')||'';pending=saved('pending');
      const maxId=window.PulseforgeMaxWorkspaceSession?.currentId?.();if(maxId)save('maxSessionId',maxId);
      if(pending)status('A previous message may need a safe retry.');
      clearInterval(eventTimer);eventTimer=setInterval(pollEvents,15000);}
    else if(next.revisionId&&selection.revisionId!==next.revisionId){selection={...selection,revisionId:next.revisionId,comparedRevisionId:null,pagePath:'/'};save('selection',selection);}
    load();});
  document.addEventListener('pulseforge:sketch-shell-closed',()=>{++generation;clearInterval(eventTimer);if(identity){save('draft',$('skTurnInput').value);save('cursor',eventCursor);}identity=null;shell=null;view=null;collaborationAvailable=false;lastKey=null;});
  document.addEventListener('pulseforge:tenant-changed',()=>{++generation;clearInterval(eventTimer);identity=null;view=null;collaborationAvailable=false;lastKey=null;$('skTurnInput').value='';$('skTurnThread').replaceChildren();});
  $('skRevisionSelect').addEventListener('change',e=>change({revisionId:e.target.value||null,comparedRevisionId:null,pagePath:'/'}));
  $('skCompareSelect').addEventListener('change',e=>change({comparedRevisionId:e.target.value||null}));
  $('skPageSelect').addEventListener('change',e=>change({pagePath:e.target.value}));
  document.querySelectorAll('[data-sk-viewport]').forEach(button=>button.addEventListener('click',()=>change({viewport:button.dataset.skViewport})));
  $('skScaleToggle').addEventListener('click',()=>change({scaleMode:selection.scaleMode==='fit'?'actual':'fit'}));
  $('skInspectorToggle').addEventListener('click',()=>setTimeout(persistSnapshot,0));
  $('skInspectorClose').addEventListener('click',()=>setTimeout(persistSnapshot,0));
  $('skTurnInput').addEventListener('input',()=>{if(identity)save('draft',$('skTurnInput').value);});
  $('skTurnForm').addEventListener('submit',async event=>{event.preventDefault();if(!identity||!selection||!view||!collaborationAvailable)return;
    const message=$('skTurnInput').value.trim();if(!message)return;
    const base=view.selected;if(selection.revisionId&&!base?.revisionHash){status('Select a verified revision before sending.');return;}
    const same=pending&&pending.text===message&&pending.baseRevisionId===selection.revisionId;
    const turn=same?pending:{schemaVersion:'sketch.studio.turn.v1',tenantId:identity.tenantId,objectiveId:identity.objectiveId,
      siteId:identity.siteId,baseRevisionId:selection.revisionId,baseManifestHash:base?.revisionHash||null,
      conversationSessionId:window.PulseforgeMaxWorkspaceSession?.currentId?.()||saved('maxSessionId')||null,
      turnId:crypto.randomUUID(),idempotencyKey:crypto.randomUUID(),text:message,
      selectedFindingRefs:findingRef?[findingRef]:[]};
    pending=turn;save('pending',turn);$('sketchStudio').dataset.turn='pending';$('skTurnSend').disabled=true;status('Waiting for Max…');
    try{const response=await fetch('/api/v1/sketch/studio/turn',{method:'POST',credentials:'same-origin',cache:'no-store',
      headers:{'Content-Type':'application/json'},body:JSON.stringify(turn)});
      if(!response.ok){status(response.status===409?'This revision changed. Review the latest version before retrying.':'Max could not confirm this request. Retry safely.');return;}
      const feedback=await response.json();if(feedback.schemaVersion!=='sketch.studio.feedback.v1'||feedback.turnId!==turn.turnId)throw Error('feedback mismatch');
      if(feedback.conversationSessionId)save('maxSessionId',feedback.conversationSessionId);
      status(feedback.status==='blocked'?'Max collaboration is unavailable for this design.':feedback.status.replaceAll('_',' '));
      const entry=document.createElement('p');entry.textContent=feedback.reply||feedback.clarification||'Max has no confirmed reply.';$('skTurnThread').append(entry);
      if(feedback.status!=='blocked'&&feedback.status!=='failed'){$('skTurnInput').value='';save('draft','');pending=null;clear('pending');}
    }catch{status('Max could not confirm this request. Retry safely.');}
    finally{$('sketchStudio').dataset.turn='idle';$('skTurnSend').disabled=!collaborationAvailable;}
  });
  window.PulseforgeSketchCanvas=Object.freeze({selection:()=>selection&&{...selection},refresh:()=>load()});
})();
