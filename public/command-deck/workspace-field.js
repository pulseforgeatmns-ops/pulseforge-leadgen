'use strict';

// The V1.2 field and working surfaces, consuming only the authenticated projection.
// This controller owns presentation; it has no fetch, business command or approval path.
(function () {
  let active = null, generation = 0;
  const domainIds = ['acquisition', 'content', 'clients', 'campaigns'];
  const node = (tag, className, text) => {
    const value = document.createElement(tag);
    if (className) value.className = className;
    if (text != null) value.textContent = String(text);
    return value;
  };
  const button = (label, action, className = '') => {
    const value = node('button', className, label); value.type = 'button';
    value.addEventListener('click', action); return value;
  };
  const rectangle = (element, rect) => {
    Object.assign(element.style, Object.fromEntries(['x', 'y', 'width', 'height']
      .map(key => [({ x: 'left', y: 'top' })[key] || key, `${rect[key]}px`])));
  };
  const clamped = (number, low, high) => Math.max(low, Math.min(high, number));

  function reset() {
    generation += 1;
    if (active) { active.observer.disconnect(); active.field.destroy(); active.root.replaceChildren(); active.root.classList.remove('lw-field-root'); }
    active = null;
    document.body.classList.remove('lw-field-active', 'lw-show-brief');
  }

  function mount(options) {
    reset();
    const root = options.root, token = generation;
    const key = options.scope ? `${options.scope}:field.v1` : null;
    let saved = {};
    try { if (key) saved = JSON.parse(localStorage.getItem(key) || '{}'); } catch (_) { /* preferences are optional */ }
    const state = window.LivingWorkspaceModel.layout(saved);
    const panelNodes = new Map();
    const alive = () => active?.token === token && root.isConnected;
    const locked = () => active.options.state.layoutLocked;
    const status = node('p', 'lw-field-status'); status.setAttribute('role', 'status');
    function persist() {
      if (!alive() || !key) return;
      try { localStorage.setItem(key, JSON.stringify(window.LivingWorkspaceModel.layout(state))); } catch (_) { /* usable without storage */ }
    }
    function update(action, geometry = false) {
      if (!alive()) return;
      if (geometry && locked()) { status.textContent = 'Layout is locked.'; return; }
      action(); persist(); paint();
    }
    function select(id) {
      if (!alive() || !active.options.objects.some(item => item.id === id)) return;
      const record = active.model.records.find(item => item.id === id);
      if (record) state.fieldFocus = record.domain;
      active.options.select(id);
    }
    function focusDomain(id) {
      if (!domainIds.includes(id)) return;
      update(() => { state.fieldFocus = id; state.lens = 'operations'; });
    }
    const controls = node('div', 'lw-workspace-controls');
    const lenses = node('nav', 'lens-control'); lenses.setAttribute('aria-label', 'Workspace lens');
    for (const [id, label] of [['operations', 'Operations'], ['entities', 'Entities'], ['objectives', 'Objectives']]) {
      const item = button(label, () => update(() => { state.lens = id; })); item.dataset.lens = id; lenses.append(item);
    }
    const search = node('input', 'lw-field-search'); search.type = 'search'; search.placeholder = 'Find a record…'; search.setAttribute('aria-label', 'Search workspace records');
    search.addEventListener('input', () => update(() => { state.lens = 'entities'; }));
    const modes = node('nav', 'field-modes'); modes.setAttribute('aria-label', 'Spatial field layout');
    for (const [id, label] of [['expanded', 'Expand field'], ['docked', 'Dock field'], ['minimized', 'Minimize field']]) {
      const item = button(label, () => {
        if (!alive() || locked()) { status.textContent = 'Layout is locked.'; return; }
        state.fieldMode = id; persist();
        active.options.setMode(id === 'expanded' ? 'spatial' : 'explore');
      }); item.dataset.fieldMode = id; modes.append(item);
    }
    const fieldDock = node('select'); fieldDock.setAttribute('aria-label', 'Field dock region');
    for (const id of ['top', 'left', 'right', 'bottom']) { const item = node('option', '', id); item.value = id; fieldDock.append(item); }
    fieldDock.addEventListener('change', () => update(() => { state.fieldDock = fieldDock.value; }, true));
    const ratio = node('input'); ratio.type = 'range'; ratio.min = '30'; ratio.max = '65'; ratio.setAttribute('aria-label', 'Spatial field size');
    ratio.addEventListener('input', () => update(() => { state.fieldRatio = Number(ratio.value) / 100; }, true));
    const refresh = button('Refresh', () => {
      if (alive()) document.dispatchEvent(new CustomEvent('pulseforge:living-refresh'));
    }); refresh.setAttribute('aria-label', 'Refresh workspace');
    const brief = button('Daily brief', () => {
      if (alive()) document.body.classList.toggle('lw-show-brief');
    });
    controls.append(lenses, search, modes, fieldDock, ratio, refresh, brief);
    const originalBrief = document.querySelector('.lc-brief');
    if (originalBrief && !originalBrief.querySelector('.lw-close-brief')) {
      const close = button('Close brief', () => document.body.classList.remove('lw-show-brief'), 'lw-close-brief');
      originalBrief.append(close);
    }
    const area = node('div', 'work-area');
    const field = node('section'); field.id = 'lwBusinessField'; field.setAttribute('aria-label', 'Business exploration field');
    const fieldHeader = node('header', 'field-header');
    const crumbs = node('nav'); crumbs.id = 'lwFieldCrumbs'; crumbs.setAttribute('aria-label', 'Field navigation');
    const zoom = node('div', 'field-header-actions');
    zoom.append(button('−', () => update(() => { state.fieldView.zoom = clamped(state.fieldView.zoom / 1.1, 0.7, 1.6); })),
      button('+', () => update(() => { state.fieldView.zoom = clamped(state.fieldView.zoom * 1.1, 0.7, 1.6); })),
      button('Reset view', () => update(() => { state.fieldView = { x: 0, y: 0, zoom: 1 }; })));
    zoom.children[0].setAttribute('aria-label', 'Zoom out'); zoom.children[1].setAttribute('aria-label', 'Zoom in');
    const listToggle = button('List', () => update(() => { active.listView = !active.listView; })); listToggle.setAttribute('aria-pressed', 'false'); zoom.append(listToggle);
    fieldHeader.append(crumbs, zoom);
    const deck = node('div'); deck.id = 'lwFieldDeck';
    const canvas = node('div'); canvas.id = 'lwBusinessCanvas';
    const atmosphere = node('div', 'field-atmosphere'); atmosphere.setAttribute('aria-hidden', 'true');
    const orbit = node('div'); orbit.id = 'lwBusinessOrbit';
    const connections = document.createElementNS('http://www.w3.org/2000/svg', 'svg'); connections.id = 'lwBusinessConnections'; connections.setAttribute('aria-hidden', 'true');
    orbit.append(connections); canvas.append(atmosphere, orbit);
    const list = node('div'); list.id = 'lwBusinessList'; list.hidden = true;
    deck.append(canvas, list); field.append(fieldHeader, deck);
    const panels = node('div'); panels.id = 'lwWorkingPanels'; panels.setAttribute('aria-label', 'Working panels');
    area.append(field, panels);
    const dock = node('nav', 'panel-tabs'); dock.setAttribute('aria-label', 'Open working panels');
    const restore = button('Reset composition', () => update(() => Object.assign(state, window.LivingWorkspaceModel.layout({})), true));
    dock.append(restore);
    root.replaceChildren(controls, area, dock, status); root.classList.add('lw-field-root');
    const renderer = window.LivingBusinessField.createSpatialField({
      host: canvas, orbit, connections, list,
      scope: () => ({ tenantId: active?.model.id, generation: token }),
      dispatch: command => {
        if (!alive() || command.tenantId !== active.model.id || command.generation !== token || command.type !== 'set_field_view') return false;
        update(() => { state.fieldView = window.LivingWorkspaceModel.layout({ fieldView: command }).fieldView; }); return true;
      },
      onFocusDomain: focusDomain, onSelectObject: record => select(record.id), onSelectObjective: record => select(record.id),
      onOverview: () => update(() => { state.fieldFocus = null; state.lens = 'operations'; }),
    });
    const observer = new ResizeObserver(() => paintGeometry()); observer.observe(area);
    active = { token, root, key, state, options, controls, area, fieldElement: field, field: renderer,
      canvas, list, orbit, crumbs, search, fieldDock, ratio, modes, lenses, dock, status, panels, panelNodes,
      observer, listView: false, model: null, projection: null, overview: null, investigationPin: null, focused: 'details' };
    for (const id of ['details', 'investigation']) {
      const panel = node('section', 'panel'); panel.dataset.toolId = id; panel.dataset.panelId = id;
      panel.setAttribute('aria-label', id === 'details' ? 'Details working panel' : 'Investigation working panel');
      const header = node('header');
      const title = button(id === 'details' ? 'Details' : 'Investigation', () => { active.focused = id; paintGeometry(); }, 'grip');
      title.setAttribute('aria-label', `Move ${id} panel; drag or use arrow keys`);
      const pin = button('Pin', () => {
        if (!alive()) return;
        if (id === 'details') {
          const s = active.options.state;
          s.following = !s.following; s.pinnedId = s.following ? null : s.selectedId;
          active.options.savePreference(); active.options.repaint();
        } else update(() => { active.investigationPin = active.investigationPin ? null : active.options.state.selectedId; });
      }); pin.setAttribute('aria-label', `Pin ${id} to this record`);
      const docking = node('select'); docking.setAttribute('aria-label', `${id} panel dock region`);
      for (const place of ['left', 'right', 'top', 'bottom', 'floating']) { const option = node('option', '', place); option.value = place; docking.append(option); }
      docking.addEventListener('change', () => update(() => { state.panels.find(item => item.id === id).dock = docking.value; }, true));
      const minimize = button('−', () => update(() => { state.panels.find(item => item.id === id).minimized = true; }, true)); minimize.setAttribute('aria-label', `Minimize ${id} panel`);
      header.append(title, pin, docking, minimize);
      const body = node('div', 'panel-body');
      const resize = button('↘', () => {}, 'resize'); resize.setAttribute('aria-label', `Resize ${id} panel; use arrow keys`);
      panel.append(header, body, resize); panels.append(panel);
      const tab = button(id === 'details' ? 'Details' : 'Investigation', () => {
        if (!alive()) return;
        const item = state.panels.find(value => value.id === id);
        if (item.minimized || active.options.state.mode === 'spatial') {
          // Only the existing manual restore is a persistent layout operation.
          update(() => {
            item.minimized = false;
            if (active.options.state.mode === 'spatial') active.options.setMode('explore');
          }, true);
        }
        foreground(id);
      }); dock.append(tab);
      panelNodes.set(id, { element: panel, body, title, pin, docking, minimize, resize, tab });
      gesture(title, id, false); gesture(resize, id, true);
    }
    function gesture(handle, id, resizing) {
      let start = null;
      handle.addEventListener('pointerdown', event => {
        if (!alive() || locked() || event.button !== 0) return;
        const box = active.panelNodes.get(id).element.getBoundingClientRect(), bounds = area.getBoundingClientRect();
        start = { pointer: event.pointerId, x: event.clientX, y: event.clientY,
          rect: { x: box.x - bounds.x, y: box.y - bounds.y, width: box.width, height: box.height }, moved: false };
        handle.setPointerCapture(event.pointerId);
      });
      handle.addEventListener('pointermove', event => {
        if (!alive() || !start || start.pointer !== event.pointerId || locked()) return;
        const dx = event.clientX - start.x, dy = event.clientY - start.y;
        if (Math.abs(dx) + Math.abs(dy) < 4 && !start.moved) return;
        start.moved = true;
        const p = state.panels.find(item => item.id === id);
        const next = resizing ? window.LivingWorkspaceGeometry.resizeGeometry(start.rect, 'se', dx, dy, { width: area.clientWidth, height: area.clientHeight })
          : { ...start.rect, x: start.rect.x + dx, y: start.rect.y + dy };
        Object.assign(p, next, { dock: 'floating' }); active.focused = id; paintGeometry();
      });
      const finish = event => {
        if (!start || start.pointer !== event.pointerId) return;
        const changed = start.moved; start = null;
        if (handle.hasPointerCapture(event.pointerId)) handle.releasePointerCapture(event.pointerId);
        if (alive() && changed) { persist(); paint(); }
      };
      handle.addEventListener('pointerup', finish); handle.addEventListener('pointercancel', finish);
      handle.addEventListener('keydown', event => {
        const delta = { ArrowLeft: [-12, 0], ArrowRight: [12, 0], ArrowUp: [0, -12], ArrowDown: [0, 12] }[event.key];
        if (!delta) return;
        event.preventDefault();
        update(() => {
          const p = state.panels.find(item => item.id === id), rect = active.panelNodes.get(id).element;
          if (p.dock !== 'floating') Object.assign(p, { x: parseFloat(rect.style.left), y: parseFloat(rect.style.top), width: rect.clientWidth, height: rect.clientHeight });
          p.dock = 'floating';
          if (resizing) { p.width = Math.max(300, p.width + delta[0]); p.height = Math.max(220, p.height + delta[1]); }
          else { p.x = Math.max(0, p.x + delta[0]); p.y = Math.max(0, p.y + delta[1]); }
        }, true);
      });
    }
  }

  function paintGeometry() {
    if (!active?.model) return;
    const a = active, mode = a.options.state.mode;
    // Focus uses the whole work area, even for a floating Details panel.
    // Project into the existing geometry engine without editing saved bounds.
    const panels = a.state.panels.map(item => ({ ...item,
      maximized: item.maximized || (mode === 'focus' && item.id === 'details'),
      minimized: item.minimized || (mode === 'focus' && item.id === 'investigation') }));
    const fieldMode = mode === 'focus' ? 'hidden' : mode === 'spatial' ? 'expanded' : a.state.fieldMode;
    // clientWidth/clientHeight round fractional CSS pixels at the clipping edge.
    const bounds = mode === 'focus' ? a.area.getBoundingClientRect() : null;
    const layout = window.LivingWorkspaceGeometry.workspaceGeometry({ ...a.state, fieldMode, panels, focused: a.focused },
      bounds?.width ?? a.area.clientWidth, bounds?.height ?? a.area.clientHeight);
    a.area.dataset.fieldMode = fieldMode;
    a.fieldElement.hidden = fieldMode === 'hidden'; rectangle(a.fieldElement, layout.field);
    for (const item of panels) {
      const panel = a.panelNodes.get(item.id), rect = layout.panels[item.id];
      panel.element.hidden = item.minimized || !rect || layout.stacked.includes(item.id) || fieldMode === 'expanded';
      if (rect) rectangle(panel.element, rect);
      panel.element.dataset.focused = String(item.id === a.focused);
      panel.element.style.zIndex = item.id === a.focused ? '12' : '10';
      panel.tab.setAttribute('aria-pressed', String(!panel.element.hidden));
    }
    a.field.render(a.model, { ...a.state, selected: a.options.state.selectedId, maxOpen: false,
      entityQuery: a.search.value, entityDomain: 'all', nodeBudget: 24, lastObjectiveId: null });
  }

  // Stacking and reading position are transient. Never restore, move or
  // repin a panel in order to complete a conversational request.
  function foreground(id, recordId) {
    const a = active, panel = a?.panelNodes.get(id);
    if (!panel || (recordId && panel.element.dataset.recordId !== recordId)
      || a.state.panels.find(p => p.id === id).minimized
      || a.options.state.mode === 'spatial'
      || (a.options.state.mode === 'focus' && id !== 'details')) return;
    a.focused = id;
    paintGeometry();
    panel.body.scrollTo(0, 0);
  }

  function recordsForDomain() {
    return active.options.objects.filter(item => !active.state.fieldFocus
      || active.model.records.find(record => record.id === item.id)?.domain === active.state.fieldFocus);
  }
  function recordButton(item) {
    const value = button(item.title || 'Untitled record', () => {
      if (!active) return; active.options.select(item.id);
    }, 'lw-object'); value.dataset.objectId = item.id;
    value.setAttribute('aria-pressed', String(active.options.state.selectedId === item.id)); return value;
  }
  function domainDetail() {
    const section = node('section', 'lw-domain-detail');
    const domain = active.model.overview.domains.find(item => item.id === active.state.fieldFocus);
    section.append(node('p', 'eyebrow', domain ? 'Operating domain' : 'Authenticated workspace'),
      node('h2', '', domain?.label || active.model.name),
      node('p', 'muted', domain?.note || 'Select a domain in the field or open one of the stored records.'));
    const records = recordsForDomain();
    if (!records.length) section.append(node('p', 'muted', 'No canonical records supplied for this domain.'));
    for (const item of records) section.append(recordButton(item));
    return section;
  }
  function investigation(item) {
    const section = node('section', 'lw-investigation');
    section.append(node('p', 'eyebrow', 'Evidence and source'), node('h2', '', item?.title || active.model.name));
    if (item) {
      section.append(node('p', '', item.verification === 'verified' ? 'Verified by the canonical source' : 'Verification unavailable in this projection'),
        node('p', '', `Source: ${item.source?.system || 'unavailable'}`),
        node('p', '', `Record: ${item.source?.recordId || 'unavailable'}`));
      for (const field of ['missing', 'uncertainty']) {
        section.append(node('h3', '', field === 'missing' ? 'Missing information' : 'Uncertainty'));
        const values = Array.isArray(item[field]) ? item[field] : [];
        for (const value of values) section.append(node('p', 'muted', String(value).replaceAll('_', ' ')));
        if (!values.length) section.append(node('p', 'muted', 'No additional evidence supplied for this field.'));
      }
    }
    section.append(node('h3', '', 'Projection sources'));
    for (const [name, source] of Object.entries(active.options.projection.sources || {})) {
      section.append(node('p', 'muted', `${name}: ${source.status || 'unavailable'}${source.reason ? ' · ' + source.reason.replaceAll('_', ' ') : ''}`));
    }
    section.append(node('p', 'muted', 'This surface reads existing evidence. It does not run research or authorize an action.'));
    return section;
  }

  function paint() {
    const a = active;
    if (!a?.model) return;
    const enteringFocus = a.options.state.mode === 'focus' && a.root.dataset.workspaceView !== 'focus';
    a.root.dataset.workspaceView = a.options.state.mode;
    a.fieldDock.value = a.state.fieldDock; a.ratio.value = String(Math.round(a.state.fieldRatio * 100));
    a.fieldDock.disabled = a.ratio.disabled = a.options.state.layoutLocked;
    for (const item of a.lenses.children) item.setAttribute('aria-pressed', String(item.dataset.lens === a.state.lens));
    const selected = a.options.objects.find(item => item.id === a.options.state.selectedId);
    const overview = button(a.model.name, () => { a.state.fieldFocus = null; a.state.lens = 'operations'; paint(); });
    const trail = node('ol'), top = node('li'); top.append(overview); trail.append(top);
    if (a.state.fieldFocus) { const domain = node('li', '', a.model.overview.domains.find(item => item.id === a.state.fieldFocus)?.label); trail.append(domain); }
    if (selected) trail.append(node('li', '', selected.title || 'Untitled record'));
    a.crumbs.replaceChildren(trail);
    a.canvas.hidden = a.listView; a.list.hidden = !a.listView;
    for (const [id, panel] of a.panelNodes) {
      const pinned = id === 'details' ? (!a.options.state.following ? a.options.state.pinnedId : null) : a.investigationPin;
      const item = a.options.objects.find(record => record.id === (pinned || selected?.id));
      if (id === 'investigation' && pinned && !item) a.investigationPin = null;
      const scroll = enteringFocus && id === 'details' ? 0 : panel.body.scrollTop;
      panel.body.replaceChildren(id === 'details' ? (item ? a.options.detailFor(item) : domainDetail()) : investigation(item));
      panel.body.scrollTop = scroll;
      panel.element.dataset.recordId = item?.id || '';
      panel.pin.textContent = pinned ? 'Follow selection' : 'Pin'; panel.pin.setAttribute('aria-pressed', String(!!pinned)); panel.pin.disabled = !item;
      panel.docking.value = a.state.panels.find(value => value.id === id).dock;
      panel.docking.disabled = panel.minimize.disabled = a.options.state.layoutLocked;
    }
    paintGeometry();
  }

  function render(options) {
    if (!active || active.root !== options.root || active.key !== (options.scope ? `${options.scope}:field.v1` : null)) mount(options);
    active.options = options;
    if (active.projection !== options.projection || active.overview !== options.overview) {
      const shell = window.PulseforgeShell;
      const tenantName = String(shell?.activeClientId) === String(options.projection.tenantId)
        ? shell?.tenantName : null;
      active.model = window.LivingWorkspaceModel.build(options.projection, options.overview,
        tenantName || `Workspace ${options.projection.tenantId}`);
      active.projection = options.projection; active.overview = options.overview;
    }
    if (active.selected !== options.state.selectedId) {
      const record = active.model.records.find(item => item.id === options.state.selectedId);
      if (record) active.state.fieldFocus = record.domain;
      active.selected = options.state.selectedId;
    }
    document.body.classList.add('lw-field-active'); paint();
    return true;
  }
  function describe() {
    const a = active;
    if (!a?.model) return null;
    const state = a.options.state;
    return { fieldDomain: a.state.fieldFocus, lens: a.state.lens,
      panels: [...a.panelNodes].map(([id, panel]) => {
        const pinned = id === 'details' ? (!state.following ? state.pinnedId : null) : a.investigationPin;
        const recordId = pinned || state.selectedId;
        return { id, recordId: a.options.objects.some(item => item.id === recordId) ? recordId : null,
          pinned: Boolean(pinned), visible: !panel.element.hidden,
          dock: a.state.panels.find(item => item.id === id).dock };
      }) };
  }
  window.LivingWorkspaceField = Object.freeze({ render, reset, describe, foreground });
}());
