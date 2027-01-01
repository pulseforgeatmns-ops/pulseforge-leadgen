(() => {
  'use strict';
  if (location.pathname.replace(/\/$/, '') !== '/ao/workspace') return;

  const $ = id => document.getElementById(id);
  const esc = value => String(value ?? '').replace(/[&<>"']/g, ch =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[ch]);
  const human = value => String(value || '').replace(/_/g, ' ').replace(/^./, c => c.toUpperCase());
  const icon = id => `<svg aria-hidden="true"><use href="#${id}"/></svg>`;
  const button = (action, label, glyph, style = '', id = '') =>
    `<button type="button" class="${style}" data-act="${action}" data-id="${esc(id)}" title="${esc(label)}" aria-label="${esc(label)}">
      ${glyph ? icon(glyph) : ''}${style.includes('square') ? '' : `<span>${esc(label)}</span>`}</button>`;
  const contactButtons = (a, canDial) =>
    (canDial ? button('dial','Phone','phone','',a.id) : '') + button('email','Email','mail','',a.id);
  const pill = (label, tone = '') => `<span class="pill ${tone}">${esc(label)}</span>`;
  const tile = (glyph, tone) => `<span class="tile ${tone}">${icon(glyph)}</span>`;
  const ext = (path, label, glyph, style = '') =>
    `<a href="/ao/${path}" target="_blank" rel="noopener" class="${style}" aria-label="${label} (new tab)" title="${label} (new tab)">${icon(glyph)}<span>${label}</span></a>`;
  const row = (action, id, title, subtitle, glyph, tone, badge = '') =>
    `<button type="button" class="row" data-act="${action}" data-id="${esc(id)}">
      ${tile(glyph,tone)}<span class="grow"><strong class="cut">${esc(title)}</strong>
      <small class="cut">${esc(subtitle)}</small></span>${badge}${icon('chevron')}</button>`;
  const quiet = text => `<p class="quiet">${esc(text)}</p>`;
  const fmt = (date, long = false) => {
    if (!date) return '';
    const d = new Date(date.length === 10 ? date + 'T12:00:00' : date);
    if (!Number.isFinite(d.getTime())) return '';
    return d.toLocaleDateString('en-US', { month: long ? 'long' : 'short', day:'numeric', ...(long ? { weekday:'long' } : {}) });
  };
  const section = (heading, body) => body ? `<section class="entry"><h3>${heading}</h3><p>${esc(body)}</p></section>` : '';
  const wave = () => `<svg class="wave" viewBox="0 0 600 210" preserveAspectRatio="none" aria-hidden="true">
    <defs><linearGradient id="flow"><stop stop-color="#b998ff" stop-opacity="0"/><stop offset=".43" stop-color="#aa92ff"/><stop offset=".83" stop-color="#cfadff"/><stop offset="1" stop-color="#87e5ff"/></linearGradient></defs>
    <g stroke="url(#flow)">${Array.from({length:54}, (_,i) =>
      `<path d="M0 ${130+i*1.8} C155 ${245-i*2} 199 ${10+i*4} 330 ${103+i*1.25} S490 ${190-i*3.6} 630 ${20+i*2}" opacity="${.18+.42*Math.sin(i/13)**2}"/>`).join('')}</g></svg>`;

  let originalScope, data, accounts, queue, page = 'home', selected = null, detail = null;
  let busy = false, filter = 'all', search = '', previous = 'home';
  const drafts = new Map(), chats = new Map();
  const accountPath = () => '/crm/accounts/' + encodeURIComponent(selected.id);
  const chatKey = () => selected?.id || '';
  function chat() {
    const key = chatKey();
    if (!chats.has(key)) chats.set(key, { messages: [], prompt: '', session: null });
    return chats.get(key);
  }

  function notice(message = '') {
    $('notice').innerHTML = message ? esc(message) + button('dismiss','Dismiss','close','bare square') : '';
  }

  function reset(message) {
    data = null;
    accounts = null;
    queue = null;
    selected = detail = null;
    chats.clear();
    drafts.clear();
    $('editor').close();
    for (const id of ['rail','bar','dock','thread']) $(id).hidden = true;
    for (const id of ['editor','thread','rail','bar']) $(id).replaceChildren();
    $('prompt').value = '';
    $('prompt').placeholder = 'Ask Max…';
    $('view').innerHTML = `<h2>${esc(message)}</h2><div class="actions">${button('reload','Reload','refresh')}<a href="/ao/crm">Open CRM</a></div>`;
  }

  async function api(path, body) {
    const res = await fetch('/ao/api' + path, {
      credentials:'same-origin', cache:'no-store', redirect:'follow',
      headers:{ Accept:'application/json', ...(data ? { 'X-AO-Workspace':data.scope } : {}),
        ...(body ? { 'Content-Type':'application/json' } : {}) },
      ...(body ? { method:'POST', body:JSON.stringify(body) } : {}),
    });
    if (res.redirected || [401,403].includes(res.status)) {
      reset('Your session changed. Sign in again to continue.');
      throw new Error('Workspace access changed.');
    }
    const result = await res.json().catch(() => null);
    if (res.status === 409 && result?.code === 'AO_WORK_CHANGED') {
      $('editor').close();
      if (selected) chats.delete(selected.id);
      await load();
      throw new Error('Work changed');
    }
    if (!res.ok || !result || result.error || result.ok === false) throw new Error('Request failed');
    return result;
  }

  async function run(fn, failure = 'Couldn’t load that information. Try again.') {
    if (busy) return;
    busy = true;
    notice();
    const control = document.activeElement;
    if (control?.tagName === 'BUTTON') control.disabled = true;
    const editing = $('editor').open && $('edit');
    if (editing) editing.inert = true;
    $('app').setAttribute('aria-busy','true');
    try { await fn(); }
    catch (err) {
      if (err.message === 'Work changed') {
        if (data) notice('The account or conversation changed. Review the refreshed queue before continuing.');
        return;
      }
      if ($('editor').open) {
        $('editor').querySelector('[role=alert]').textContent = failure;
        $('editor').scrollTop = $('editor').scrollHeight;
      } else if (data) notice(failure);
    } finally {
      busy = false;
      if (control?.tagName === 'BUTTON') control.disabled = false;
      if (editing) editing.inert = false;
      $('app').removeAttribute('aria-busy');
    }
  }

  async function load(receipt = '') {
    try {
      const fresh = await api('/workspace');
      if (!fresh.scope || (originalScope && fresh.scope !== originalScope)) return reset('Your session changed. Reload to continue.');
      originalScope = fresh.scope;
      if (fresh.acting !== !!document.getElementById('pfAoImpersonationBanner')) return reset('Reload to verify who you’re acting as.');
      data = fresh;
      accounts = new Map(data.accounts.map(a => [a.id, a]));
      queue = data.queue.map(id => accounts.get(id)).filter(Boolean);
      for (const id of new Set([...drafts.keys(), ...chats.keys()])) {
        if (id && !accounts.get(id)?.available) { drafts.delete(id); chats.delete(id); }
      }
      for (const id of ['rail','bar','dock']) $(id).hidden = false;
      show('home');
      notice(receipt);
    } catch {
      if (data || !$('view').querySelector('[data-act=reload]')) {
        data = null;
        selected = detail = null;
        for (const id of ['rail','bar','dock']) $(id).hidden = true;
        $('view').innerHTML = `<h2>Workspace unavailable</h2><p>Refresh to check your assigned work.</p>
          <div class="actions">${button('refresh','Refresh','refresh')}<a href="/ao/crm">Open CRM</a></div>`;
      }
      if (!$('view').querySelector('[data-act=reload]')) notice(receipt);
    }
  }

  function shell() {
    const nav = (key, label, glyph, count) =>
      `<button data-act="${key}" aria-label="${label}" title="${label}" ${page === key ? 'class="on" aria-current="page"' : ''}>
      ${icon(glyph)}<span>${label}</span><span class="count">${count ?? ''}</span></button>`;
    $('rail').innerHTML = `<div class="brand">${icon('brand')}<span>Pulseforge</span></div>
      ${nav('home','Today','home',queue.length)}${nav('accounts','My Accounts','book',accounts.size)}
      ${nav('resume','Continue','chat',ongoing().length)}
      <span class="label">Tools</span>${ext('field','Field Mode','pin') }${ext('crm','Open CRM','book','secondary')}
      <div class="grow"></div>
      <div class="user"><span class="grow cut">${esc(data.name)}<small>Acquisition Operator</small></span>
      <a href="/logout" aria-label="Log out" title="Log out">${icon('exit')}</a></div>`;
    $('bar').innerHTML = `${page === 'account' ? button('back','Back','back','bare square') : ''}
      <span class="grow cut">${esc(selected?.name || ({home:'Today', accounts:'My Accounts', resume:'Continue working'})[page])}</span>
      ${button('search','Find account','find','bare')}<kbd>Ctrl K</kbd>${button('refresh','Refresh workspace','refresh','bare square')}`;
    $('prompt').value = chat().prompt;
    $('prompt').placeholder = selected ? 'Ask Max about ' + selected.name : 'Ask Max about your accounts…';
    $('dock').hidden = !data.active || (selected && !selected.available);
    $('thread').hidden = true;
    $('thread').replaceChildren();
  }

  function ongoing() {
    const list = [];
    for (const [id, items] of drafts) for (const type of Object.keys(items)) {
      list.push(row(type,id,accounts.get(id).name,
        {outcome:'Outcome notes',flag:'Flag for Jake',followup:'Follow-up draft'}[type],'pen','gold',pill('Unsaved','gold')));
    }
    const seen = new Set();
    for (const [id, thread] of chats) {
      const preview = thread.prompt || thread.messages.at(-1)?.content;
      if (!preview) continue;
      seen.add(id);
      list.push(row('resumeChat',id,accounts.get(id)?.name || 'Ask Max',preview,'chat','blue'));
    }
    for (const c of data.conversations) {
      if (seen.has(c.id)) continue;
      seen.add(c.id);
      list.push(row('resumeChat',c.id,accounts.get(c.id).name,c.preview || 'Continue with Max','chat','blue'));
    }
    return list;
  }

  function due(a) {
    if (a.help) return 'With Jake';
    if (a.overdue) return 'Overdue';
    if (a.today) return 'Due today';
    if (a.due) return fmt(a.due);
    return human(a.status);
  }

  function accountRow(a) {
    const label = a.review || (!a.available ? 'View only' : due(a));
    return row('open',a.id,a.name,human(a.action) || a.segment || human(a.status),'book',
      a.overdue ? 'gold' : 'blue',pill(label,a.overdue ? 'gold' : ''));
  }

  function home() {
    const next = queue.find(a => !a.help);
    const dueNow = queue.filter(a => a.today || a.overdue).length;
    const work = ongoing();
    const title = !data.active ? 'Your queue is paused' : next ? next.name :
      queue.length ? 'Waiting on Jake' : 'Nothing due right now';
    const context = !data.active ? 'Your assigned accounts are available to review.' : next ?
      [human(next.action) || 'Review account',due(next),next.segment].filter(Boolean).join(' · ') :
      queue.length ? 'Check your flagged accounts for updates.' : 'Review your accounts or pick up an earlier conversation.';
    return `<div class="between"><h1>${esc(data.greeting || 'Your day')}</h1><p class="date">${esc(fmt(data.date,true))}</p></div>
      <section class="hero stack">${wave()}<div class="kicker">Up next</div><h2>${esc(title)}</h2>
        <p>${esc(context)}</p><div class="actions">${next ?
          button('brief','Brief me','spark','primary',next.id) + contactButtons(next,next.canDial) +
          button('open','View account','arrow','bare',next.id) :
          button('accounts','My Accounts','book','primary')}</div></section>
      <div class="columns">
        <section class="card"><div class="between"><h2>Today’s queue</h2>${button('queue','View all ('+queue.length+')',null,'link')}</div>
          ${queue.length ? `<p>${dueNow} due or overdue · ${queue.filter(a=>a.help).length} with Jake</p>` +
            queue.slice(0,4).map(accountRow).join('') : quiet(data.active ? 'No tasks due today.' : 'No tasks while paused.')}</section>
        <section class="card"><div class="between"><h2>Continue working</h2>${work.length ? button('resume','View all',null,'link') : ''}</div>
          ${work.length ? work.slice(0,4).join('') : quiet('Your unfinished notes and conversations with Max will appear here.')}</section>
      </div>
      <div class="actions">${ext('field','Field Mode','pin') }${ext('crm','Open CRM','book')}
      ${button('help','With Jake','flag','bare')}</div>`;
  }

  function list() {
    const all = [...accounts.values()];
    const groups = { all, queue, help:all.filter(a => a.help), due:queue.filter(a => a.today || a.overdue) };
    const labels = { all:'All', queue:'Today', due:'Due', help:'With Jake' };
    const rows = groups[filter].filter(a => [a.name,a.segment,a.note,a.action].some(v =>
      String(v || '').toLowerCase().includes(search.trim().toLowerCase())));
    $('results').innerHTML = `<div class="tabs">${Object.keys(groups).map(k =>
      `<button data-act="filter" data-id="${k}" aria-pressed="${k === filter}" class="${k === filter ? 'on' : ''}">${labels[k]} · ${groups[k].length}</button>`).join('')}</div>
      <div>${rows.map(accountRow).join('') || quiet('No matching accounts.')}</div>`;
  }

  function account() {
    const a = selected, d = detail, s = d.sales_state, contact = d.contact;
    const status = a.review || human(s.current_status);
    const context = [contact.name,contact.role,contact.email].filter(Boolean).join(' · ');
    const timeline = d.history.map(h => section(esc([human(h.outcome || h.activity_type),fmt(h.occurredOn || h.occurredAt || h.created_at)].filter(Boolean).join(' · ')),h.notes || 'Activity recorded')).join('');
    const next = d.call_prohibited ? 'Review non-call options' : human(s.next_action || a.action);
    return `<div class="between wrap"><h1>${esc(a.name)}</h1>${pill(status)}</div>
      <div class="columns account">
      <div class="stack">
        <section class="card stack">
          <div class="between"><span class="kicker">Next action</span>${pill(due(a),a.overdue ? 'gold' : '')}</div>
          <h2>${esc(a.available ? (a.help ? 'Waiting on Jake' : next || 'Review account') : 'View only')}</h2>
          ${a.help ? section('Help requested',s.help_reason || 'Waiting for review') : ''}
          ${a.available ? `<div class="actions">${button('brief','Brief me','spark','primary')}
            ${button('outcome','Log outcome','pen')}</div>` : ''}
          ${section('Contact',context || 'No contact listed') }${section('Location',d.summary.address)}
          ${a.available ? `<div class="actions">${contactButtons(a,contact.phone && !d.call_prohibited)}
            ${button('flag','Flag for Jake','flag')}</div>` : ''}
        </section>
        <section class="card stack"><h2>Account context</h2>
          ${section('Why this account',d.summary.why_account_matters || a.why || 'No background recorded yet.')}
          ${section('Approach',d.summary.recommended_angle)}
          ${section('Suggested opener',!d.call_prohibited && d.open_task?.suggested_opener)}</section>
      </div>
      <section class="card stack"><h2>Activity</h2>${timeline || quiet('No activity recorded yet.')}</section></div>`;
  }

  function show(target) {
    if (target !== 'account') selected = detail = null;
    page = target;
    shell();
    $('view').innerHTML = page === 'home' ? home() : page === 'account' ? account() :
      page === 'resume' ? `<h1>Continue working</h1><section class="card">${ongoing().join('') || quiet('No unfinished work.')}</section>` :
        `<h1>My Accounts</h1><input type="search" id="query" aria-label="Search accounts" placeholder="Search company, segment or notes" value="${esc(search)}"><section id="results" class="card stack"></section>`;
    if (page === 'accounts') list();
    $('view').scrollTop = 0;
    $('view').focus({ preventScroll:true });
  }

  async function openAccount(id) {
    if (!accounts.has(id)) throw new Error();
    const result = await api('/crm/accounts/' + encodeURIComponent(id));
    if (result.prospect_id !== id || String(result.summary.assigned_ao_id) !== data.owner) throw new Error();
    if (page !== 'account') previous = page;
    selected = accounts.get(id);
    if (result.sales_state.ao_paused || ['dead','not_a_fit','lost','won'].includes(result.sales_state.current_status)) {
      selected.available = false;
    }
    detail = result;
    show('account');
  }

  function renderChat() {
    const t = chat();
    $('thread').hidden = false;
    $('thread').innerHTML = `<div class="between"><strong class="cut">Max · ${esc(selected?.name || 'My Accounts')}</strong>
      ${button('chat','Close conversation','close','bare square')}</div>
      ${t.messages.map(m => `<p class="bubble ${m.role === 'user' ? 'question' : ''}">${esc(m.content)}</p>`).join('') ||
        quiet(selected ? 'Ask for a brief or talk through your next move.' : 'Try “Which accounts should I prioritize?”')}`;
    $('thread').scrollTop = $('thread').scrollHeight;
  }

  async function restore() {
    const t = chat();
    if (!selected || t.session) return;
    const prior = data.conversations.find(c => c.id === selected.id);
    if (!prior) return;
    const { conversation:c } = await api('/max/conversations/' + encodeURIComponent(prior.session));
    if (c.prospect_id !== selected.id || c.session_id !== prior.session) throw new Error();
    if (!['active','reopened'].includes(c.status)) return;
    t.session = c.session_id;
    t.messages = c.messages;
  }

  async function brief() {
    await restore();
    const t = chat();
    const result = await api('/max/prospect-brief', {
      prospect_id:selected.id, session_id:t.session, source:'crm_card_brief_button',
    });
    if (!result.session_id || result.prospect_id !== selected.id || !result.brief) throw new Error();
    t.session = result.session_id;
    t.messages.push({ role:'max', content:result.brief });
    renderChat();
    $('thread').scrollTop = Math.max(0, $('thread').lastElementChild.offsetTop - 60);
  }

  // A navigation shortcut in the Max bar. No model or send request is needed.
  function emailRequest(message) {
    const command = message.toLowerCase().replace(/\s+/g,' ').replace(/[.!?]+$/,'')
      .replace(/^(?:(?:hey )?max[, ]+)?(?:(?:can|could|would) you )?(?:please )?/, '')
      .replace(/,? please$/, '');
    return /^(?:open|show(?: me)?|pull up|bring up|reopen) (?:(?:the|my|an?|our|that|this) )?(?:latest |last |saved )?(?:follow[- ]?up )?(?:e-?mail(?: draft)?|draft(?: e-?mail)?)(?: (?:for|to) (.+))?$/.exec(command);
  }

  async function emailFromMax(name) {
    const eligible = [...accounts.values()].filter(a=>a.available);
    const exact = name ? eligible.filter(a=>a.name?.toLowerCase() === name) : [];
    if (exact.length === 1 || (!name && selected)) return openEmail(exact[0]?.id || selected.id);
    // An unqualified request from Today must never silently choose the first account.
    $('editor').innerHTML = `<div class="head between"><h2 id="edit-title">Which account?</h2>
      ${button('close','Close','close','bare square')}</div>
      <div class="stack email-panel">
        <input id="email-search" type="search" placeholder="Search assigned accounts" aria-label="Search assigned accounts">
        <div id="email-options"></div></div>`;
    const list = $('email-options'), input = $('email-search');
    input.value = name || '';
    const filterChoices = () => {
      const query = input.value.trim().toLowerCase();
      list.innerHTML = eligible.filter(a=>a.name?.toLowerCase().includes(query))
        .map(a=>row('email',a.id,a.name,a.segment || human(a.status),'mail','blue')).join('')
        || quiet('No matching accounts available. Try a different name.');
    };
    input.oninput = filterChoices;
    filterChoices();
    $('editor').showModal();
  }

  async function openEmail(id) {
    if ($('editor').open) $('editor').close();
    if (!data.active || !accounts.get(id)?.available) return;
    await openAccount(id);
    if (!selected.available) return notice('Email is unavailable for this account.');
    if (drafts.get(id)?.followup) return edit('followup');
    const { drafts: saved } = await api(accountPath() + '/followup/drafts');
    const latest = saved.find(d => d.emailDraft || d.subjectLine || d.alternateShortNote);
    if (!latest) return edit('followup');
    $('editor').innerHTML = `<div class="head between"><div><h2 id="edit-title">Saved email draft</h2>
      <small>${esc(selected.name)}${latest.createdAt ? ' · ' + esc(fmt(latest.createdAt)) : ''}</small></div>
      ${button('close','Close','close','bare square')}</div>
      <div class="stack email-panel">${draftContent(latest)}
        <small>Saved in the CRM. Nothing has been sent from this workspace.</small>
        <div class="actions">${button('close','Close',null,'bare')}${button('new-email','New draft','mail','primary')}</div>
      </div>`;
    $('editor').showModal();
    $('editor').scrollTop = 0;
  }

  async function ask() {
    const t = chat();
    const message = t.prompt.trim();
    if (!message || !data.active || (selected && !selected.available)) return;
    $('prompt').readOnly = true;
    try {
      await restore();
      // The established brief action binds the prospect before the first account question.
      const request = emailRequest(message);
      if (request) {
        t.prompt = $('prompt').value = '';
        try { return await emailFromMax(request[1]); }
        catch (err) {
          if (data && err.message !== 'Work changed') notice('Couldn’t open that email. Check the account and try again.');
          if (err.message === 'Work changed') throw err;
          return;
        }
      }
      if (selected && !t.session) await brief();
      const result = await api('/max/ask', { message, session_id:t.session, prospect_id:selected?.id || null });
      if (!result.reply || !result.session_id || (t.session && result.session_id !== t.session)) {
        t.session = null;
        throw new Error();
      }
      t.session = result.session_id;
      t.messages.push({ role:'user', content:message },{ role:'max', content:result.reply });
      t.prompt = $('prompt').value = '';
      renderChat();
    } finally { $('prompt').readOnly = false; }
  }

  const titles = { outcome:'Log outcome', flag:'Flag for Jake', followup:'Email follow-up' };
  const options = values => values.map(o =>
    `<option value="${esc(o.value ?? o)}">${esc(o.label ?? human(o))}</option>`).join('');
  function fields(type) {
    if (type === 'outcome') return `
      <label>Outcome<select name="outcome" required><option value="">Select what happened</option>${options(data.outcomes)}</select></label>
      <label>Notes<textarea name="notes" required placeholder="What did you learn?"></textarea></label>
      <div class="columns"><label>Next action<select name="next_action" required><option value="">Choose an action</option>${options(data.nextActions)}</select></label>
      <label>Next action date<input type="date" name="next_action_date"></label></div>
      <details><summary>Update contact</summary><div class="stack">
        <label>Contact name<input name="contact_name"></label><label>Role<input name="contact_role"></label>
      </div></details>
      <p>Saving updates the CRM and completes the current account task. Choose Needs Jake to request help.</p>`;
    if (type === 'flag') return `<label>Reason<select name="reason">${options(data.reasons)}</select></label>
      <label>Note (optional)<textarea name="note" placeholder="What do you need from Jake?"></textarea></label>
      <p>Jake will see this request in his review inbox.</p>`;
    return `<label>Notes for the draft<textarea name="aoNotes" placeholder="What should the follow-up cover?"></textarea></label>
      <label>Contact name<input name="contactName" value="${esc(detail.contact.name)}"></label>
      <label>Contact email<input type="email" name="contactEmail" value="${esc(detail.contact.email)}"></label>
      <p>Review and save a draft to this account. Nothing will be sent.</p><div id="preview"></div>`;
  }

  function rememberDraft() {
    const form = $('edit');
    const items = drafts.get(selected.id) || {};
    items[form.dataset.type] = { values:Object.fromEntries(new FormData(form)) };
    drafts.set(selected.id,items);
    if (form.dataset.type === 'followup') {
      $('preview').replaceChildren();
      $('confirm').textContent = 'Generate draft';
    }
  }

  function removeDraft(type) {
    const items = drafts.get(selected.id);
    if (!items) return;
    delete items[type];
    if (!Object.keys(items).length) drafts.delete(selected.id);
  }

  function draftContent(draft) {
    return `<div class="stack">
      ${section('Approach',draft.recommendedFollowUpAngle)}
      ${section('Approval', [draft.approvalPath,draft.approvalReason].filter(Boolean).join(' · '))}
      ${section('Review', (draft.warnings || []).join('\n'))}
      ${section('Subject',draft.subjectLine)}${section('Email draft',draft.emailDraft)}
      ${section('Short note',draft.alternateShortNote)}${section('Next action',draft.nextActionAfterSend)}</div>`;
  }

  function preview(draft) {
    $('preview').innerHTML = draftContent(draft);
    $('confirm').textContent = 'Save draft to CRM';
  }

  function edit(type) {
    const saved = drafts.get(selected.id)?.[type];
    const label = { outcome:'Save outcome', flag:'Flag for Jake', followup:'Generate draft' }[type];
    $('editor').innerHTML = `<div class="head between"><div><h2 id="edit-title">${titles[type]}</h2>
      <small>${esc(selected.name)}</small></div>${button('close','Close','close','bare square')}</div>
      <form id="edit" class="stack" autocomplete="off" data-type="${type}">${fields(type)}
        <small>Unfinished work stays in this tab until you reload or sign out.</small>
        <p role="alert"></p><div class="actions">${button('discard','Discard',null,'bare')}
        <button class="primary" id="confirm">${label}</button></div></form>`;
    if (saved) {
      for (const [key,value] of Object.entries(saved.values)) $('edit').elements.namedItem(key).value = value;
      if (saved.generated) preview(saved.generated.draft);
    } else if (type === 'flag') $('edit').elements.reason.value = 'other';
    $('edit').oninput = rememberDraft;
    $('edit').onsubmit = e => {
      e.preventDefault();
      run(submit, 'Couldn’t confirm this update. Your work is still here. Check the account before retrying.');
    };
    $('editor').showModal();
    $('editor').scrollTop = 0;
  }

  async function submit() {
    const form = $('edit'), type = form.dataset.type;
    const values = Object.fromEntries(new FormData(form));
    const error = form.querySelector('[role=alert]');
    error.textContent = '';
    let result, receipt;
    if (type === 'outcome') {
      if (!values.notes.trim()) { error.textContent = 'Enter notes before saving.'; return; }
      result = await api(accountPath() + '/outcome', { ...values, notes:values.notes.trim(),
        task_id:selected.task || undefined, help_needed:values.outcome === 'needs_jake' });
      if (result.ok !== true) throw new Error();
      receipt = 'Outcome saved';
    } else if (type === 'flag') {
      result = await api(accountPath() + '/flag-for-jake',values);
      if (!result.flag && !result.duplicate) throw new Error();
      receipt = result.duplicate ? 'Already flagged for Jake' : 'Flagged for Jake';
    } else {
      const generated = drafts.get(selected.id)?.followup?.generated;
      if (!generated) {
        result = await api(accountPath() + '/followup/draft',{
          ...values, recommendedNextAction:detail.sales_state.next_action,
        });
        const snapshot = result.input_snapshot;
        if (!result.draft || snapshot?.accountId !== selected.id || String(snapshot.assignedAoId) !== data.owner ||
            String(snapshot.tenantId) !== data.scope.split('/')[0]) throw new Error();
        rememberDraft();
        drafts.get(selected.id).followup.generated = result;
        preview(result.draft);
        $('preview').scrollIntoView({ block:'start' });
        return;
      }
      result = await api(accountPath() + '/followup/save',{
        draft:generated.draft, input_snapshot:generated.input_snapshot,
      });
      if (result.ok !== true) throw new Error();
      receipt = 'Draft saved to CRM';
    }
    removeDraft(type);
    $('editor').close();
    await load(receipt + ' · ' + selected.name);
  }

  async function act(action, id) {
    if (action === 'reload') return location.reload();
    if (action === 'refresh') return load();
    if (action === 'dismiss') return;
    if (action === 'close' || action === 'discard') {
      if (action === 'discard') removeDraft($('edit').dataset.type);
      $('editor').close();
      return;
    }
    if (action === 'back') return show(previous);
    if (['home','resume'].includes(action)) return show(action);
    if (['accounts','search','queue','help'].includes(action)) {
      filter = ['help','queue'].includes(action) ? action : 'all';
      search = '';
      show('accounts');
      if (action === 'search') $('query').focus();
      return;
    }
    if (action === 'filter') { filter = id; return list(); }
    if (action === 'dial') {
      const account = accounts.get(id || selected?.id);
      if (!data.active || !account?.available) return;
      const { tel } = await api('/workspace/accounts/' + encodeURIComponent(account.id) + '/phone');
      if (!/^tel:\+?\d{7,15}$/.test(tel)) return notice('Calling is unavailable for this account.');
      location.assign(tel);
      return;
    }
    if (action === 'email' || action === 'followup') return openEmail(id || selected?.id);
    if (action === 'new-email' && selected?.available) {
      $('editor').close();
      return edit('followup');
    }
    if (id && selected?.id !== id) await openAccount(id);
    if (action === 'open') return;
    if (!data.active || (selected && !selected.available)) return;
    if (action === 'chat' || action === 'resumeChat') {
      if (action === 'chat' && !$('thread').hidden) { $('thread').hidden = true; return; }
      await restore();
      renderChat();
      $('prompt').focus();
      return;
    }
    if (!selected) return;
    if (action === 'brief') return brief();
    if (Object.hasOwn(titles,action)) edit(action);
  }

  $('editor').oncancel = e => { if (busy) e.preventDefault(); };
  $('prompt').oninput = () => { chat().prompt = $('prompt').value; };
  $('ask').onsubmit = e => { e.preventDefault(); run(ask,'Max couldn’t confirm a reply. Your question is still here.'); };
  document.addEventListener('input',e => { if (e.target.id === 'query') { search = e.target.value; list(); } });
  document.addEventListener('click',e => {
    const b = e.target.closest('[data-act]');
    if (b) run(() => act(b.dataset.act,b.dataset.id), b.dataset.act === 'dial' ? 'Calling is unavailable for this account.' : undefined);
  });
  document.addEventListener('keydown', e => {
    if (!data || $('editor').open) return;
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
      e.preventDefault();
      run(() => act('search'));
    }
    if (e.key === 'Escape') $('thread').hidden = true;
  });
  window.addEventListener('pageshow',e => { if (e.persisted) location.reload(); });
  run(async () => {
    await window.AoImpersonationBanner.mountAoImpersonationBanner();
    await load();
  });
})();
