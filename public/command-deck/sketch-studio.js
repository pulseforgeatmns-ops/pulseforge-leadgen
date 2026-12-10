'use strict';

// Presentation only. The server authorizes every open; no action here admits Sketch work.
(function () {
  const root = document.getElementById('sketchStudio');
  if (!root) return;
  const max = document.getElementById('maxWorkspace');
  const $ = id => document.getElementById(id);
  const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
  const entries = new Set(['max_conversation','sketch_objective','objective_artifact','command_deck_link']);
  const statuses = new Set(['requested','queued','blocked_dependency','claimed','running','awaiting_verification','recovery_required','completed','failed','cancelled','escalated']);
  let phase = 'closed';
  let generation = 0;
  let intent = null;
  let returnContext = null;
  let returnFocus = null;
  let activeController = null;
  let shell = null;
  let occupied = [];

  function validIntent(value) {
    if (!value || value.schemaVersion !== 'sketch.studio.open.v1' || !entries.has(value.entry)
      || !['tenantId','objectiveId','siteId'].every(k => ID.test(value[k] || ''))
      || (value.revisionId != null && !ID.test(value.revisionId))
      || (value.artifactId != null && !ID.test(value.artifactId))
      || (value.entry === 'objective_artifact' && !value.artifactId)) throw new Error('Invalid Studio entry');
    return { schemaVersion:value.schemaVersion, tenantId:value.tenantId, objectiveId:value.objectiveId,
      siteId:value.siteId, entry:value.entry, revisionId:value.revisionId || null, artifactId:value.artifactId || null };
  }
  function activeTenant() { return String(window.PulseforgeTenantCoordinator?.getActiveClientId?.() || ''); }
  function setText(id, value) { $(id).textContent = value; }
  function setPhase(next) { phase = next; root.dataset.phase = next; }
  function setStage(eyebrow, title, description, status) {
    setText('skStageEyebrow', eyebrow); setText('skStageTitle', title);
    setText('skStageDescription', description); setText('skStatus', status);
    setText('skCanvasState', status.toUpperCase());
  }
  function setInspector(open) {
    $('skInspector').hidden = !open;
    $('skInspectorToggle').setAttribute('aria-expanded', String(open));
    if (!open && document.activeElement === $('skInspectorClose')) $('skInspectorToggle').focus();
  }
  function snapshotReturn() {
    returnContext = { schemaVersion:'sketch.workspace.return.v1', view:max && !max.hidden ? 'max_workspace':'living_workspace',
      focusId:document.activeElement?.id || null, scrollX:window.scrollX, scrollY:window.scrollY,
      maxWasOpen:Boolean(max && !max.hidden), maxDraft:$('mxAskInput')?.value || '' };
    returnFocus = document.activeElement;
  }
  function occupy() {
    occupied = [];
    for (const child of document.body.children) {
      if (child === root || child.tagName === 'SCRIPT') continue;
      occupied.push({ node:child, inert:child.inert, hidden:child === max ? child.hidden : undefined });
      if (child === max && !max.hidden) max.hidden = true;
      child.inert = true;
    }
    document.body.style.overflow = 'hidden';
  }
  function release() {
    for (const item of occupied) {
      item.node.inert = item.inert;
      if (item.hidden !== undefined) item.node.hidden = item.hidden;
    }
    occupied = [];
    document.body.style.overflow = returnContext?.maxWasOpen ? 'hidden' : '';
  }
  function locationIntent() {
    const p = new URLSearchParams(location.search);
    if (!p.has('sketchSite')) return null;
    return { schemaVersion:'sketch.studio.open.v1', tenantId:activeTenant(), objectiveId:p.get('sketchObjective'),
      siteId:p.get('sketchSite'), entry:'command_deck_link', revisionId:p.get('sketchRevision'), artifactId:null };
  }
  function writeLocation(open) {
    const url = new URL(location.href);
    for (const key of ['sketchSite','sketchObjective','sketchRevision']) url.searchParams.delete(key);
    if (open) { url.searchParams.set('sketchSite',open.siteId); url.searchParams.set('sketchObjective',open.objectiveId);
      if (open.revisionId) url.searchParams.set('sketchRevision',open.revisionId); }
    history.replaceState(history.state,'',url.pathname+url.search+url.hash);
  }
  function render(data) {
    if (!data || data.schemaVersion !== 'sketch.studio.shell.v1' || data.tenantId !== intent.tenantId
      || data.objectiveId !== intent.objectiveId || data.siteId !== intent.siteId) throw new Error('Studio context mismatch');
    if (data.snapshot && (data.snapshot.tenantId !== intent.tenantId || data.snapshot.objectiveId !== intent.objectiveId
      || data.snapshot.siteId !== intent.siteId)) throw new Error('Studio snapshot mismatch');
    if (data.task && (!statuses.has(data.task.state) || data.task.taskId !== data.snapshot?.taskId)) throw new Error('Studio task mismatch');
    shell = data;
    const rev = intent.revisionId || data.snapshot?.selectedRevisionId || data.currentRevisionId;
    setText('skTitle','Sketch Studio');
    setText('skRevision',rev ? `Revision ${rev}` : 'No revision selected');
    setText('skDetailObjective',intent.objectiveId); setText('skDetailSite',intent.siteId);
    setText('skDetailRevision',rev || 'No revision');
    setText('skDetailTask',data.task ? `${data.task.state.replaceAll('_',' ')} · ${data.task.taskId}` : 'No active task');
    setText('skViewport',`${(data.snapshot?.viewport || 'desktop').toUpperCase()} VIEW`);
    setInspector(Boolean(data.snapshot?.inspectorOpen));
    const state = data.task?.state;
    if (state === 'running' || state === 'claimed' || state === 'queued' || state === 'requested')
      setStage('WORK IN PROGRESS','The design is taking shape.','Max is tracking the current task. You can leave and return without restarting it.','Running');
    else if (state === 'awaiting_verification')
      setStage('VERIFYING','The details matter.','The result is awaiting verification before it can be shown as complete.','Verifying');
    else if (state === 'failed' || state === 'recovery_required' || state === 'blocked_dependency' || state === 'escalated')
      setStage('ATTENTION NEEDED','A pause in the process.','Return to Max for the next step. Your existing revisions remain available.','Needs attention');
    else if (rev)
      setStage('REVISION READY','A new perspective awaits.','This revision is retained. Open the details to review its current status.','Review');
    else
      setStage('YOUR CREATIVE SPACE','A clearer view of what’s next.','No design revision is available for this objective yet.','Empty');
    $('skInspectorToggle').textContent = rev && state === 'completed' ? 'Review details' : 'Details';
    setPhase('ready');
    document.dispatchEvent(new CustomEvent('pulseforge:sketch-shell-ready', { detail:{ intent:{...intent}, shell:data } }));
  }
  async function load(open, token) {
    setPhase('loading_snapshot');
    const query = new URLSearchParams({ objectiveId:open.objectiveId, siteId:open.siteId, entry:open.entry });
    if (open.revisionId) query.set('revisionId',open.revisionId);
    if (open.artifactId) query.set('artifactId',open.artifactId);
    // Admin/manager active-client context is selected by the shared tenant coordinator.
    activeController = new AbortController();
    const response = await fetch(`/api/v1/sketch/studio/shell?${query}`, { credentials:'same-origin',cache:'no-store',signal:activeController.signal });
    if (token !== generation) return;
    if (response.status === 401 || response.status === 403 || response.status === 404) {
      setPhase('access_lost'); setStage('ACCESS REQUIRED','This space is unavailable.','Return to your workspace or switch to the authorized client.','Access lost'); return;
    }
    if (!response.ok) throw new Error('Studio snapshot unavailable');
    const data = await response.json();
    if (token !== generation || activeTenant() !== open.tenantId) return;
    render(data);
  }
  async function open(value) {
    const requested = validIntent(value);
    if (activeTenant() !== requested.tenantId) throw new Error('Studio tenant mismatch');
    if (phase !== 'closed') {
      if (intent?.siteId === requested.siteId && intent?.objectiveId === requested.objectiveId) {
        intent = requested;
        const token=++generation;activeController?.abort();
        await load(intent,token);
        return;
      }
      close();
    }
    // Do not stack another dialog or its focus trap beneath Studio.
    const activeDialog = [...document.querySelectorAll('[role="dialog"][aria-modal="true"]')]
      .find(node => node !== root && node !== max && !node.hidden && getComputedStyle(node).display !== 'none');
    if (activeDialog) throw new Error('Close the current dialog before opening Studio');
    intent = requested; shell = null; snapshotReturn(); setPhase('authorizing');
    root.hidden = false; occupy(); writeLocation(intent);
    setText('skTitle','Sketch Studio'); setText('skRevision','Opening objective');
    setInspector(false); setStage('OPENING STUDIO','Preparing your canvas.','Checking this objective and restoring your place.','Opening');
    $('skClose').focus();
    const token = ++generation;
    try { await load(intent,token); }
    catch (error) { if (token === generation && error.name !== 'AbortError') {
      setPhase('error'); setStage('UNAVAILABLE','We couldn’t restore this space.','Your design work was not restarted. Close Studio and try again.','Unavailable');
    } }
  }
  function close(options = {}) {
    if (phase === 'closed') return;
    document.dispatchEvent(new CustomEvent('pulseforge:sketch-shell-closed', { detail:{ intent:{...intent} } }));
    ++generation; activeController?.abort(); activeController = null;
    root.hidden = true; setPhase('closed'); setInspector(false); release();
    writeLocation(null);
    if (!options.lostTenant) {
      window.scrollTo(returnContext?.scrollX || 0,returnContext?.scrollY || 0);
      if (returnContext?.maxWasOpen && $('mxAskInput') && $('mxAskInput').value !== returnContext.maxDraft)
        $('mxAskInput').value = returnContext.maxDraft;
      if (returnFocus?.isConnected && !returnFocus.closest('[hidden]')) returnFocus.focus();
      else if (returnContext?.focusId) $(returnContext.focusId)?.focus();
    }
    intent = null; shell = null; returnContext = null; returnFocus = null;
  }
  function focusables() { return [...root.querySelectorAll('button:not([hidden]):not(:disabled),[href],input:not(:disabled),textarea:not(:disabled)')]
    .filter(node => !node.closest('[hidden]') && getComputedStyle(node).visibility !== 'hidden'); }
  root.addEventListener('keydown', event => {
    if (event.key === 'Escape') { event.preventDefault(); event.stopPropagation();
      if (!$('skInspector').hidden) setInspector(false); else close(); }
    if (event.key === 'Tab') { const list=focusables(); if (!list.length) return;
      const first=list[0], last=list[list.length-1];
      if (event.shiftKey && document.activeElement === first) { event.preventDefault();last.focus(); }
      else if (!event.shiftKey && document.activeElement === last) { event.preventDefault();first.focus(); } }
  });
  $('skClose').addEventListener('click',() => close());
  $('skInspectorToggle').addEventListener('click',() => setInspector($('skInspector').hidden));
  $('skInspectorClose').addEventListener('click',() => setInspector(false));
  $('skReturnMax').addEventListener('click',() => { const wasMax=returnContext?.maxWasOpen, objectiveId=intent?.objectiveId; close();
    if (!wasMax) document.dispatchEvent(new CustomEvent('pulseforge:sketch-return-max',{ detail:{ objectiveId } })); });
  document.addEventListener('pulseforge:sketch-studio-open', event => { open(event.detail).catch(() => {}); });
  document.addEventListener('pulseforge:tenant-changed',() => { if (phase !== 'closed') close({ lostTenant:true }); });
  function refresh() { if (phase !== 'closed' && intent) {
    if (activeTenant() !== intent.tenantId) { close({ lostTenant:true }); return; }
    const token=++generation; activeController?.abort(); load(intent,token).catch(() => {
      if (token === generation) { setPhase('error');setStage('UNAVAILABLE','We couldn’t verify this space.','Return to your workspace and reopen Studio.','Unavailable'); }
    });
  } }
  window.addEventListener('focus',refresh);
  document.addEventListener('focusin',event => { if (phase !== 'closed' && !root.contains(event.target)) $('skClose').focus(); });
  window.PulseforgeSketchStudio = Object.freeze({ open, close, refresh, isOpen:() => phase !== 'closed', state:() => phase });
  const deepLink = () => { if (!new URLSearchParams(location.search).has('sketchSite')) return;
    if (!activeTenant()) { document.addEventListener('pulseforge:shell-ready',deepLink,{ once:true }); return; }
    const value=locationIntent(); if (value) open(value).catch(() => {}); };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded',deepLink,{ once:true }); else deepLink();
})();
