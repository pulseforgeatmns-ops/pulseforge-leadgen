'use strict';

(function () {
  const intentApi = window.OperatorOutcomeIntent;
  if (!intentApi) return;

  const {
    OPERATOR_OUTCOMES,
    MONETARY_FIELD_BY_OUTCOME,
    STEP_LABELS,
    buildPreviewIntent,
    filterProspects,
  } = intentApi;

  let prospects = [];
  let selectedId = null;
  let previewSession = null;
  let confirmResult = null;
  let generation = 0;
  let previewBusy = false;
  let confirmBusy = false;
  let previousFocus = null;
  let previousOverflow = '';

  const node = (tag, text, cls) => {
    const el = document.createElement(tag);
    if (text != null) el.textContent = String(text);
    if (cls) el.className = cls;
    return el;
  };

  const dialog = node('section', null, 'cr-overlay oo-overlay');
  dialog.id = 'operatorOutcome';
  dialog.hidden = true;
  dialog.setAttribute('role', 'dialog');
  dialog.setAttribute('aria-modal', 'true');
  dialog.setAttribute('aria-labelledby', 'ooTitle');
  dialog.innerHTML = [
    '<div class="cr-backdrop" data-oo-close></div>',
    '<div class="cr-panel">',
    '<header class="cr-header">',
    '<div><p class="cr-eyebrow">YOUR WORKSPACE · OUTCOMES</p>',
    '<h2 id="ooTitle">Record outcome</h2>',
    '<p id="ooSubtitle" class="cr-muted"></p></div>',
    '<button type="button" class="cr-button" data-oo-close aria-label="Close record outcome">Close</button>',
    '</header>',
    '<p id="ooNotice" class="cr-notice" role="status" aria-live="polite"></p>',
    '<div class="cr-layout">',
    '<aside class="cr-sidebar oo-sidebar">',
    '<input id="ooSearch" type="search" placeholder="Search prospects" aria-label="Search prospects" autocomplete="off">',
    '<div id="ooList" class="cr-list" aria-label="Prospects in this workspace"></div>',
    '</aside>',
    '<article id="ooMain" class="cr-detail" aria-label="Outcome form and preview"></article>',
    '</div></div>',
  ].join('');
  document.body.append(dialog);

  const $ = (id) => document.getElementById(id);

  const activeTenant = () => window.PulseforgeTenantCoordinator?.getActiveClientId?.()
    ?? window.PulseforgeShell?.activeClientId
    ?? window.PulseforgeShell?.context?.active_client_id;

  const userRole = () => window.PulseforgeShell?.context?.user?.role || null;

  function notice(text, { error = false } = {}) {
    $('ooNotice').textContent = text || '';
    $('ooNotice').classList.toggle('cr-error', Boolean(error));
  }

  function current(token) {
    return !dialog.hidden && token === generation;
  }

  function canAuthorize() {
    return ['admin', 'manager'].includes(userRole());
  }

  async function apiJson(path, options = {}) {
    const headers = { Accept: 'application/json', ...(options.body ? { 'Content-Type': 'application/json' } : {}) };
    const response = await fetch(path, {
      credentials: 'same-origin',
      ...options,
      headers: { ...headers, ...(options.headers || {}) },
      ...(options.body ? { body: JSON.stringify(options.body) } : {}),
    });
    let data = null;
    try {
      data = await response.json();
    } catch (_) {
      data = {};
    }
    if (!response.ok) {
      const err = Object.assign(new Error(data.message || data.error || 'Request failed'), {
        status: response.status,
        body: data,
      });
      throw err;
    }
    return data;
  }

  function prospectLabel(row) {
    const name = `${row.first_name || ''} ${row.last_name || ''}`.trim() || 'Unnamed contact';
    const parts = [name];
    if (row.company_name) parts.push(row.company_name);
    if (row.email) parts.push(row.email);
    return parts.join(' · ');
  }

  function renderProspectList() {
    const list = $('ooList');
    list.replaceChildren();
    const tenant = activeTenant();
    const rows = filterProspects(prospects, $('ooSearch').value, tenant);
    for (const row of rows) {
      const button = node('button', null, 'cr-draft');
      button.type = 'button';
      button.dataset.prospectId = row.id;
      button.setAttribute('aria-pressed', String(row.id === selectedId));
      const copy = node('span', null, 'cr-draft-copy');
      copy.append(node('strong', prospectLabel(row)));
      const meta = [
        row.status ? `Status: ${row.status}` : null,
        row.vertical ? row.vertical : null,
        row.phone ? row.phone : null,
      ].filter(Boolean).join(' · ');
      if (meta) copy.append(node('span', meta));
      button.append(node('span', '◇', 'cr-text-thumb'), copy);
      button.addEventListener('click', () => selectProspect(row.id));
      list.append(button);
    }
    if (!rows.length) {
      list.append(node('p', prospects.length ? 'No prospects match this search.' : 'No prospects in this workspace.', 'cr-muted'));
    }
  }

  function clearPreviewState() {
    previewSession = null;
    confirmResult = null;
  }

  function selectProspect(id) {
    selectedId = id;
    clearPreviewState();
    renderProspectList();
    renderForm();
  }

  function readFormFields(form) {
    const outcome = form.querySelector('#ooOutcome')?.value;
    const effectiveDate = form.querySelector('#ooEffectiveDate')?.value || '';
    const notes = form.querySelector('#ooNotes')?.value || '';
    const monetaryDollars = {};
    const centsKey = MONETARY_FIELD_BY_OUTCOME[outcome];
    if (centsKey) {
      monetaryDollars[centsKey] = form.querySelector('#ooMonetary')?.value ?? '';
    }
    return { outcome, effectiveDate, notes, monetaryDollars };
  }

  function monetaryLabelFor(outcome) {
    const map = {
      QUOTED: 'Quoted value (USD)',
      BOOKED: 'Booked value (USD)',
      COMPLETED: 'Completed value (USD)',
      PAID: 'Collected revenue (USD)',
    };
    return map[outcome] || null;
  }

  function renderForm() {
    const main = $('ooMain');
    main.replaceChildren();
    clearPreviewState();
    notice('');

    if (!selectedId) {
      main.append(
        node('h3', 'Select a prospect'),
        node('p', 'Search and choose the prospect this outcome applies to. You do not need to know their ID.', 'cr-muted'),
      );
      return;
    }

    const prospect = prospects.find((p) => p.id === selectedId);
    main.append(node('h3', prospect ? prospectLabel(prospect) : 'Selected prospect'));
    if (prospect) {
      const meta = node('p', null, 'oo-prospect-meta');
      meta.textContent = [
        prospect.id,
        prospect.status ? `status ${prospect.status}` : null,
      ].filter(Boolean).join(' · ');
      main.append(meta);
    }

    const form = node('form', null, 'oo-form');
    form.id = 'ooForm';
    form.setAttribute('novalidate', 'novalidate');

    const outcomeLabel = node('label', null);
    outcomeLabel.append(node('span', 'Outcome'), (() => {
      const select = node('select');
      select.id = 'ooOutcome';
      select.required = true;
      for (const value of OPERATOR_OUTCOMES) {
        const opt = node('option', value.replace(/_/g, ' '), null);
        opt.value = value;
        select.append(opt);
      }
      select.addEventListener('change', () => {
        clearPreviewState();
        updateMoneyVisibility(form);
        const preview = form.querySelector('.oo-preview');
        if (preview) preview.remove();
        const actions = form.querySelector('.oo-actions');
        if (actions) {
          actions.querySelector('[data-oo-confirm]')?.setAttribute('hidden', '');
        }
      });
      return select;
    })());
    form.append(outcomeLabel);

    const moneyWrap = node('div', null, 'oo-money');
    moneyWrap.hidden = true;
    const moneyLabel = node('label', null);
    moneyLabel.id = 'ooMoneyLabel';
    const moneyInput = node('input');
    moneyInput.type = 'number';
    moneyInput.id = 'ooMonetary';
    moneyInput.min = '0';
    moneyInput.step = '0.01';
    moneyInput.inputMode = 'decimal';
    moneyInput.placeholder = 'Leave blank if unknown';
    moneyLabel.append(node('span', 'Value'), moneyInput);
    moneyWrap.append(moneyLabel);
    form.append(moneyWrap);

    const dateLabel = node('label', null);
    const dateInput = node('input');
    dateInput.type = 'date';
    dateInput.id = 'ooEffectiveDate';
    dateLabel.append(node('span', 'Effective date (optional)'), dateInput);
    form.append(dateLabel);

    const notesLabel = node('label', null);
    const notesArea = node('textarea');
    notesArea.id = 'ooNotes';
    notesArea.maxLength = 4000;
    notesArea.placeholder = 'Optional operator notes';
    notesLabel.append(node('span', 'Notes (optional)'), notesArea);
    form.append(notesLabel);

    const actions = node('div', null, 'oo-actions');
    const previewBtn = node('button', 'Preview changes', null);
    previewBtn.type = 'button';
    previewBtn.className = 'cr-button cr-primary';
    previewBtn.dataset.ooPreview = '1';
    previewBtn.addEventListener('click', () => runPreview(form, previewBtn));

    const confirmBtn = node('button', 'Confirm outcome', null);
    confirmBtn.type = 'button';
    confirmBtn.className = 'cr-button cr-primary';
    confirmBtn.dataset.ooConfirm = '1';
    confirmBtn.hidden = true;
    confirmBtn.addEventListener('click', () => runConfirm(confirmBtn));

    const cancelPreviewBtn = node('button', 'Cancel preview', null);
    cancelPreviewBtn.type = 'button';
    cancelPreviewBtn.className = 'cr-button';
    cancelPreviewBtn.dataset.ooCancelPreview = '1';
    cancelPreviewBtn.addEventListener('click', () => {
      clearPreviewState();
      renderForm();
    });

    actions.append(previewBtn, confirmBtn, cancelPreviewBtn);
    form.append(actions);

    form.addEventListener('keydown', (event) => {
      if (event.key === 'Enter' && event.target.tagName !== 'TEXTAREA') {
        event.preventDefault();
      }
    });

    form.addEventListener('submit', (event) => event.preventDefault());
    main.append(form);
    updateMoneyVisibility(form);
  }

  function updateMoneyVisibility(form) {
    const outcome = form.querySelector('#ooOutcome')?.value;
    const wrap = form.querySelector('.oo-money');
    const label = form.querySelector('#ooMoneyLabel span');
    const labelText = monetaryLabelFor(outcome);
    if (!wrap) return;
    if (labelText) {
      wrap.hidden = false;
      if (label) label.textContent = labelText;
    } else {
      wrap.hidden = true;
      const input = form.querySelector('#ooMonetary');
      if (input) input.value = '';
    }
  }

  function formatMoneyField(field) {
    if (!field) return { text: 'Unknown', unknown: true };
    if (field.status === 'UNKNOWN' || field.display === 'UNKNOWN') {
      return { text: 'Unknown', unknown: true };
    }
    return { text: field.display || 'Unknown', unknown: false };
  }

  function renderPreviewPanel(container, session) {
    const existing = container.querySelector('.oo-preview');
    if (existing) existing.remove();

    const resolution = session.resolution || {};
    if (resolution.status === 'NOT_FOUND') {
      container.append(node('p', 'No matching prospect was found for this workspace. Check the selected record or try another prospect.', 'oo-blocker'));
      return;
    }
    if (resolution.status === 'AMBIGUOUS') {
      const amb = node('div', null, 'oo-blocker');
      amb.append(node('p', 'More than one record matches. Select a single prospect from the list, then preview again.'));
      const list = node('ul');
      for (const candidate of resolution.candidates || []) {
        list.append(node('li', candidate.label || candidate.entityId || 'Candidate'));
      }
      amb.append(list);
      container.append(amb);
      return;
    }

    const preview = session.preview;
    if (!preview) {
      container.append(node('p', 'Preview is unavailable.', 'oo-blocker'));
      return;
    }

    const panel = node('div', null, 'oo-preview');
    panel.append(node('h4', 'Proposed changes (not applied yet)'));

    const dl = node('dl');
    const addRow = (title, value, { unknown = false } = {}) => {
      const dt = node('dt', title);
      const dd = unknown ? node('dd', value, 'oo-unknown') : node('dd', value);
      dl.append(dt, dd);
    };

    addRow('Resolved prospect', preview.matched?.label || preview.matched?.prospectId || selectedId);
    addRow('Requested outcome', session.intent?.requestedOutcome || '');
    addRow('Lifecycle path', preview.proposed?.pathLabel || `${preview.current?.lifecycle} → ${preview.proposed?.lifecycle}`);
    if (preview.proposed?.steps?.length) {
      const stepsDd = node('dd');
      const ul = node('ul');
      for (const step of preview.proposed.steps) {
        const li = node('li');
        const label = STEP_LABELS[step.action] || step.action;
        li.textContent = label;
        if (step.from || step.to) {
          li.append(document.createTextNode(` (${[step.from, step.to].filter(Boolean).join(' → ')})`));
        }
        if (step.provenance?.kind === 'DERIVED_FROM_CONFIRMED_OUTCOME') {
          li.append(node('span', ' · derived intermediate state', 'oo-step-derived'));
        }
        ul.append(li);
      }
      stepsDd.append(ul);
      dl.append(node('dt', 'Downstream updates'), stepsDd);
    }

    const monetary = preview.monetary || {};
    for (const [key, label] of [
      ['quotedValue', 'Quoted value'],
      ['bookedValue', 'Booked value'],
      ['completedValue', 'Completed value'],
      ['collectedRevenue', 'Collected revenue'],
    ]) {
      const formatted = formatMoneyField(monetary[key]);
      addRow(label, formatted.text, { unknown: formatted.unknown });
    }

    if (session.intent?.effectiveDate) addRow('Effective date', session.intent.effectiveDate);
    if (session.intent?.notes) addRow('Notes', session.intent.notes);
    addRow('Outcome provenance', 'Operator reported');
    if (preview.attribution?.preserved || preview.attribution?.leadSource) {
      const src = preview.attribution?.leadSource || preview.matched?.source || 'On file';
      addRow('Acquisition attribution (preserved)', src);
    }

    if (preview.summaryLines?.length) {
      const summary = node('details');
      const summaryTitle = node('summary', 'Summary lines');
      summary.append(summaryTitle, node('p', preview.summaryLines.join('\n'), 'cr-muted'));
      panel.append(dl, summary);
    } else {
      panel.append(dl);
    }

    panel.append(node('p', 'Nothing is committed until you choose Confirm below.', 'cr-footnote'));
    container.append(panel);
  }

  function surfaceApiError(err) {
    if (err?.body?.error === 'CATALOG_LOAD_FAILED') {
      notice('Entity catalog could not be loaded. This is an infrastructure issue — not a missing prospect. Try again later or contact support.', { error: true });
      return;
    }
    if (err.status === 401) {
      notice('Your session expired. Sign in again, then reopen Record outcome.', { error: true });
      return;
    }
    if (err.status === 403) {
      notice('You do not have permission to record outcomes in this workspace.', { error: true });
      return;
    }
    if (err.message === 'invalid_monetary') {
      notice('Enter a valid dollar amount, or leave the field blank for unknown.', { error: true });
      return;
    }
    notice(err.message || 'Something went wrong. Try again.', { error: true });
  }

  async function runPreview(form, button) {
    if (previewBusy || confirmBusy || !selectedId) return;
    const token = generation;
    const fields = readFormFields(form);
    let body;
    try {
      body = buildPreviewIntent({
        prospectId: selectedId,
        requestedOutcome: fields.outcome,
        effectiveDate: fields.effectiveDate || undefined,
        notes: fields.notes,
        monetaryDollars: fields.monetaryDollars,
      });
    } catch (err) {
      surfaceApiError(err);
      return;
    }

    previewBusy = true;
    button.disabled = true;
    notice('Building preview…');
    clearPreviewState();
    form.querySelector('[data-oo-confirm]')?.setAttribute('hidden', '');

    try {
      const session = await apiJson('/api/v1/outcomes/preview', { method: 'POST', body });
      if (!current(token)) return;
      previewSession = {
        intent: session.intent,
        resolution: session.resolution,
        preview: session.preview,
        plan: session.plan,
        authority: session.authority,
      };
      renderPreviewPanel(form, session);
      if (session.resolution?.status === 'RESOLVED' && session.preview?.requiresConfirmation) {
        const confirmBtn = form.querySelector('[data-oo-confirm]');
        if (confirmBtn) confirmBtn.hidden = false;
        notice('Review the proposal, then choose Confirm or Cancel preview.');
      } else if (session.resolution?.status === 'NOT_FOUND') {
        notice('Prospect not found in the outcome catalog.', { error: true });
      } else if (session.resolution?.status === 'AMBIGUOUS') {
        notice('Ambiguous match — refine the prospect selection.', { error: true });
      } else {
        notice('Preview completed with no confirmable changes.');
      }
    } catch (err) {
      if (!current(token)) return;
      surfaceApiError(err);
    } finally {
      previewBusy = false;
      button.disabled = false;
    }
  }

  async function runConfirm(button) {
    if (confirmBusy || !previewSession?.preview) return;
    const token = generation;
    confirmBusy = true;
    button.disabled = true;
    notice('Confirming outcome…');
    try {
      const result = await apiJson('/api/v1/outcomes/confirm', {
        method: 'POST',
        body: {
          confirmed: true,
          confirmationToken: previewSession.preview.confirmationToken,
          previewSession,
        },
      });
      if (!current(token)) return;
      confirmResult = result;
      renderConfirmResult($('ooMain'), result);
      notice(result.idempotentReplay ? 'This outcome was already confirmed (idempotent replay).' : 'Outcome confirmed.');
    } catch (err) {
      if (!current(token)) return;
      surfaceApiError(err);
    } finally {
      confirmBusy = false;
      button.disabled = false;
    }
  }

  function renderConfirmResult(main, result) {
    main.replaceChildren();
    main.append(node('h3', result.idempotentReplay ? 'Already confirmed' : 'Outcome confirmed'));
    const box = node('div', null, 'oo-result');
    const lines = [];
    if (result.receipt?.requestedOutcome) lines.push(`Outcome: ${result.receipt.requestedOutcome}`);
    if (result.receipt?.receiptId) lines.push(`Receipt: ${result.receipt.receiptId}`);
    if (result.receipt?.lifecycle?.after) lines.push(`Lifecycle: ${result.receipt.lifecycle.after}`);
    if (result.receipt?.revenueState?.collectedRevenue) {
      const cr = result.receipt.revenueState.collectedRevenue;
      lines.push(`Collected revenue: ${cr.display || cr.status || '—'}`);
    }
    box.append(node('p', lines.join(' · ') || 'Confirmation recorded.'));
    if (result.idempotentReplay) box.append(node('p', 'Idempotent replay — no additional mutations were performed.', 'cr-muted'));
    main.append(box);
    previewSession = null;
  }

  async function loadProspects() {
    const token = ++generation;
    notice('');
    $('ooList').replaceChildren(node('p', 'Loading prospects…', 'cr-muted'));
    try {
      const rows = await apiJson('/api/prospects');
      if (!current(token)) return;
      prospects = Array.isArray(rows) ? rows : [];
      renderProspectList();
      renderForm();
    } catch (err) {
      if (!current(token)) return;
      prospects = [];
      $('ooList').replaceChildren();
      $('ooMain').replaceChildren(node('p', err.status === 403
        ? 'You cannot load prospects in this workspace.'
        : 'Prospects could not be loaded.', 'oo-blocker'));
      if (err.status === 401) notice('Session expired. Sign in again.', { error: true });
      else surfaceApiError(err);
    }
  }

  function open() {
    if (!canAuthorize()) return false;
    if (activeTenant() == null) {
      notice('Select an active workspace before recording outcomes.', { error: true });
    }
    if (dialog.hidden) {
      previousFocus = document.activeElement;
      previousOverflow = document.body.style.overflow;
    }
    dialog.hidden = false;
    document.body.style.overflow = 'hidden';
    selectedId = null;
    clearPreviewState();
    $('ooSearch').value = '';
    $('ooSubtitle').textContent = window.PulseforgeShell?.tenantName
      ? `${window.PulseforgeShell.tenantName} · Governed outcome capture`
      : 'Governed outcome capture';
    dialog.querySelector('button[data-oo-close]')?.focus();
    loadProspects();
    return true;
  }

  function close() {
    if (confirmBusy) return;
    generation += 1;
    dialog.hidden = true;
    prospects = [];
    selectedId = null;
    clearPreviewState();
    previewBusy = false;
    confirmBusy = false;
    $('ooList').replaceChildren();
    $('ooMain').replaceChildren();
    notice('');
    document.body.style.overflow = previousOverflow;
    if (previousFocus?.isConnected) previousFocus.focus();
  }

  $('ooSearch').addEventListener('input', () => renderProspectList());
  dialog.querySelectorAll('[data-oo-close]').forEach((btn) => btn.addEventListener('click', close));
  dialog.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') {
      event.preventDefault();
      event.stopPropagation();
      close();
    }
  });

  document.addEventListener('pulseforge:tenant-changing', () => { if (!dialog.hidden) close(); });
  document.addEventListener('pulseforge:tenant-changed', () => { if (!dialog.hidden) close(); });
  document.addEventListener('pulseforge:record-outcome', () => open());
  document.addEventListener('click', (event) => {
    const link = event.target.closest('a[href="/command-deck#record-outcome"]');
    if (link && location.pathname === '/command-deck') {
      event.preventDefault();
      open();
    }
  });
  window.addEventListener('hashchange', () => {
    if (location.hash === '#record-outcome' && location.pathname === '/command-deck') open();
  });

  window.PulseforgeOperatorOutcome = { open, close, canAuthorize };
})();