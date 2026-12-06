/* SPEC-PENNY-GADS-005 — Penny acquisition Living Workspace (render-only).
   The browser renders the composed workspace; it never computes attribution. */
(function attach(root) {
  'use strict';

  const SOURCE_LABEL = {
    google_ads_platform: 'Google platform',
    pulseforge_first_party: 'Pulseforge first-party',
  };
  const SCOPE_LABEL = {
    campaign_deterministic: 'Campaign · deterministic',
    channel_deterministic: 'Channel · deterministic',
    campaign_inferred: 'Campaign · inferred',
    channel_inferred: 'Channel · inferred',
    non_google: 'Other channel',
    unattributed: 'Unattributed',
  };
  const STAGE_LABEL = {
    impressions: 'Impressions', clicks: 'Clicks', captured: 'Captured leads', qualified: 'Qualified',
    quoted: 'Quoted', booked: 'Booked', completed: 'Completed', paid: 'Paid',
  };
  const EVIDENCE_LABEL = {
    OBSERVED: 'observed',
    DERIVED_FROM_CONFIRMED_OUTCOME: 'derived from confirmed outcome',
    DERIVED_FROM_LATER_STATE: 'derived from later state',
  };
  const HALF_OBJECTS = new Set(['penny-acq-funnel', 'penny-acq-spend-value']);

  function usd(cents, { compact = false } = {}) {
    if (cents == null) return null;
    const dollars = cents / 100;
    if (compact && Math.abs(dollars) >= 10000) return `$${(dollars / 1000).toFixed(1)}k`;
    return `$${dollars.toLocaleString('en-US', { minimumFractionDigits: dollars % 1 ? 2 : 0, maximumFractionDigits: 2 })}`;
  }
  function num(value) { return value == null ? null : Number(value).toLocaleString('en-US'); }
  function pct(value) { return value == null ? null : `${(value * 100).toFixed(1)}%`; }
  function roasText(r) { return r && r.status === 'AVAILABLE' ? `${r.value.toFixed(2)}×` : null; }
  function ratioUsd(r) { return r && r.status === 'AVAILABLE' ? usd(Math.round(r.value)) : null; }
  function display(value, unit) {
    if (value == null) return null;
    return unit === 'usd_cents' ? usd(value) : num(value);
  }
  function esc(text) {
    return String(text == null ? '' : text).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  }
  function unavailable(text) { return text == null ? '<span class="unavailable">Unavailable</span>' : esc(text); }

  /** Pinned objects first, then the saved order, then any new objects. */
  function orderObjects(objects, layout) {
    const saved = (layout && Array.isArray(layout.order)) ? layout.order : [];
    const pinned = new Set((layout && layout.pinned) || []);
    const rank = (id) => { const i = saved.indexOf(id); return i === -1 ? saved.length + objects.findIndex((o) => o.id === id) : i; };
    return [...objects].sort((a, b) => (Number(pinned.has(b.id)) - Number(pinned.has(a.id))) || (rank(a.id) - rank(b.id)));
  }

  function sourceChip(source) {
    const cls = source === 'google_ads_platform' ? 'platform' : 'first-party';
    return `<span class="pa-source ${cls}">${esc(SOURCE_LABEL[source] || source)}</span>`;
  }

  // ---- object renderers --------------------------------------------------

  function renderStrip(data) {
    const tile = (m, extra = '') => `
      <div class="pa-tile ${extra}" data-metric="${esc(m.id)}">
        <div class="l">${esc(m.label)}</div>
        <div class="v">${unavailable(display(m.value, m.unit))}</div>
        <div class="n">${sourceChip(m.source)}${m.note ? ` · ${esc(m.note)}` : ''}</div>
      </div>`;
    const r = data.ratios;
    return `
      <div class="pa-group-label">Business value</div>
      <div class="pa-strip">${data.businessOutcomes.map((m) => tile(m)).join('')}</div>
      <div class="pa-group-label">Google platform signals — reported by Google, not Pulseforge outcomes</div>
      <div class="pa-strip">${data.platformSignals.map((m) => tile(m, 'platform-signal')).join('')}</div>
      <div class="pa-strip-sub">
        <span>Cost / captured lead <b>${unavailable(ratioUsd(r.costPerCapturedLeadCents))}</b></span>
        <span>Qualified <b>${unavailable(num(data.qualifiedLeads))}</b></span>
        <span>Cost / qualified <b>${unavailable(ratioUsd(r.costPerQualifiedLeadCents))}</b></span>
        <span>Cost / booked customer <b>${unavailable(ratioUsd(r.costPerBookedCustomerCents))}</b></span>
        <span>Booked ROAS <b>${unavailable(roasText(r.bookedRoas))}</b></span>
        <span>Completed revenue <b>${unavailable(usd(data.completedRevenue.cents))}</b></span>
        <span>Collected ROAS <b>${unavailable(roasText(r.collectedRoas))}</b></span>
        <span>CTR <b>${unavailable(pct(r.ctr && r.ctr.value))}</b></span>
        <span>CPC <b>${unavailable(ratioUsd(r.cpcCents))}</b></span>
      </div>`;
  }

  function renderFunnel(data) {
    const platform = data.stages.filter((s) => s.source === 'google_ads_platform');
    const firstParty = data.stages.filter((s) => s.source === 'pulseforge_first_party');
    const maxOf = (rows) => Math.max(1, ...rows.map((s) => s.value || 0));
    const row = (s, max) => {
      const total = s.value || 0;
      const width = total ? Math.max(2, (total / max) * 100) : 0;
      let segments;
      if (s.source === 'google_ads_platform') {
        segments = `<span class="platform" style="width:100%"></span>`;
      } else {
        const obs = s.evidence ? s.evidence.observed : total;
        const der = total - obs;
        segments = `${obs ? `<span class="observed" style="width:${(obs / total) * 100}%"></span>` : ''}${der ? `<span class="derived" style="width:${(der / total) * 100}%"></span>` : ''}`;
      }
      return `
        <div class="pa-funnel-row" data-stage="${esc(s.stage)}" tabindex="0">
          <span class="name">${esc(STAGE_LABEL[s.stage] || s.stage)}</span>
          <span class="pa-bar-track"><span class="pa-bar" style="width:${width}%">${segments}</span></span>
          <span class="val">${s.value == null ? 'Unavailable' : num(s.value)}</span>
        </div>`;
    };
    return `
      <div class="pa-legend">
        <span><i style="background:var(--series-platform)"></i>Google platform</span>
        <span><i style="background:var(--series-first-party)"></i>Pulseforge first-party · observed</span>
        <span><i style="background:repeating-linear-gradient(45deg,var(--series-first-party) 0 3px,transparent 3px 6px);border:1px solid var(--series-first-party)"></i>derived</span>
      </div>
      <div class="pa-group-label">Google platform · ${esc(platform[0] ? platform[0].eventSystem : '')}</div>
      ${platform.map((s) => row(s, maxOf(platform))).join('')}
      <div class="pa-funnel-divider"></div>
      <div class="pa-group-label">Pulseforge first-party · stage event dates</div>
      ${firstParty.map((s) => row(s, maxOf(firstParty))).join('')}
      <p class="pa-note">Separate event systems, separate scales. Each first-party stage counts subjects whose own stage date falls in the range, so a later stage can exceed an earlier one. Inferred attribution is excluded.</p>`;
  }

  function niceMax(v) {
    if (v <= 0) return 100;
    const p = Math.pow(10, Math.floor(Math.log10(v)));
    const n = v / p;
    return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 5 ? 5 : 10) * p;
  }

  function renderSpendValue(data) {
    const pts = data.points;
    const series = [
      { key: 'spendCents', color: 'var(--series-platform)', label: 'Google Ads spend' },
      { key: 'bookedRevenueCents', color: 'var(--series-first-party)', label: 'Booked revenue' },
      { key: 'collectedRevenueCents', color: 'var(--series-collected)', label: 'Collected revenue' },
    ];
    const W = 640; const H = 240; const L = 52; const R = 120; const T = 12; const B = 28;
    const values = pts.flatMap((p) => series.map((s) => p[s.key]).filter((v) => v != null));
    const yMax = niceMax(Math.max(0, ...values));
    const x = (i) => L + (pts.length <= 1 ? 0 : (i / (pts.length - 1)) * (W - L - R));
    const y = (v) => T + (1 - v / yMax) * (H - T - B);
    const ticks = [0, 0.25, 0.5, 0.75, 1].map((f) => f * yMax);
    const endLabels = [];
    const lines = series.map((s) => {
      const segs = pts.map((p, i) => (p[s.key] == null ? null : `${x(i).toFixed(1)},${y(p[s.key]).toFixed(1)}`));
      if (segs.every((v) => v == null)) return '';
      const last = [...pts.keys()].reverse().find((i) => pts[i][s.key] != null);
      endLabels.push({ text: s.label, x: x(last) + 6, y: y(pts[last][s.key]) + 4 });
      return `<polyline fill="none" stroke="${s.color}" stroke-width="2" stroke-linejoin="round" points="${segs.filter(Boolean).join(' ')}"/>`;
    }).join('');
    // De-overlap direct labels: keep >= 13px apart, stacking upward from the lowest.
    endLabels.sort((a, b) => b.y - a.y);
    for (let i = 1; i < endLabels.length; i += 1) {
      if (endLabels[i - 1].y - endLabels[i].y < 13) endLabels[i].y = endLabels[i - 1].y - 13;
    }
    const labels = endLabels.map((l) => `<text class="label" x="${l.x}" y="${l.y}">${esc(l.text)}</text>`).join('');
    const every = Math.max(1, Math.ceil(pts.length / 6));
    const xLabels = pts.map((p, i) => (i % every === 0 || i === pts.length - 1)
      ? `<text x="${x(i)}" y="${H - 8}" text-anchor="middle">${esc(p.bucketStart.slice(5))}</text>` : '').join('');
    const spendSeries = data.series.find((s) => s.key === 'spendCents');
    return `
      <div class="pa-legend">${series.map((s) => `<span><i class="line" style="background:${s.color}"></i>${esc(s.label)}</span>`).join('')}
        <span>· ${esc(data.bucket === 'day' ? 'daily' : 'weekly (Mon start)')}</span></div>
      ${spendSeries && spendSeries.availability !== 'AVAILABLE' ? '<p class="pa-note">Google Ads spend is unavailable for this range; the spend line is not drawn (not zero).</p>' : ''}
      <div class="pa-chart" data-chart="spend-value">
        <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Google Ads spend against booked and collected revenue">
          <g class="grid">${ticks.map((t) => `<line x1="${L}" x2="${W - R}" y1="${y(t)}" y2="${y(t)}"/>`).join('')}</g>
          <g class="axis">${ticks.map((t) => `<text x="${L - 6}" y="${y(t) + 3}" text-anchor="end">${esc(usd(t, { compact: true }))}</text>`).join('')}${xLabels}</g>
          ${lines}${labels}
          <line class="pa-crosshair" x1="0" x2="0" y1="${T}" y2="${H - B}" stroke="var(--text-muted)" stroke-width="1" visibility="hidden"/>
          <rect class="pa-hit" x="${L}" y="${T}" width="${W - L - R}" height="${H - T - B}" fill="transparent"/>
        </svg>
      </div>
      <details><summary class="pa-note">Table view</summary>
        <table class="pa-table"><thead><tr><th>Period</th>${series.map((s) => `<th>${esc(s.label)}</th>`).join('')}</tr></thead>
        <tbody>${pts.map((p) => `<tr><td>${esc(p.bucketStart)}</td>${series.map((s) => `<td>${p[s.key] == null ? '—' : esc(usd(p[s.key]))}</td>`).join('')}</tr>`).join('')}</tbody></table>
      </details>
      <p class="pa-note">One axis (USD). Booked and collected revenue are never merged. Revenue lines are deterministic Google Ads attribution only.</p>`;
  }

  function moneyCell(m) {
    if (!m) return '—';
    if (m.status === 'PARTIAL') return 'Partial';
    return m.cents == null ? '—' : esc(usd(m.cents));
  }

  function renderCampaigns(data) {
    const rows = data.campaigns.map((c) => `
      <tr><td>${esc(c.name || c.externalCampaignId)}</td>
        <td>${c.platform.spendCents == null ? '—' : esc(usd(c.platform.spendCents))}</td>
        <td>${c.platform.clicks == null ? '—' : esc(num(c.platform.clicks))}</td>
        <td>${esc(num(c.firstParty.capturedLeads))}</td>
        <td>${esc(num(c.firstParty.bookedCustomers))}</td>
        <td>${moneyCell(c.firstParty.bookedRevenue)}</td>
        <td>${esc(usd(c.firstParty.collectedRevenueCents))}</td>
        <td>${unavailable(ratioUsd(c.cacCents))}</td>
        <td>${unavailable(roasText(c.bookedRoas))}</td>
        <td>${unavailable(roasText(c.collectedRoas))}</td></tr>`).join('');
    const block = (title, scopeCls, g, extra = '') => `
      <div class="pa-block"><h3>${esc(title)} <span class="pa-scope ${scopeCls}">${esc(scopeCls || 'deterministic')}</span></h3>
        <div class="pa-strip-sub">
          <span>Captured leads <b>${esc(num(g.capturedLeads))}</b></span>
          <span>Booked customers <b>${esc(num(g.bookedCustomers))}</b></span>
          <span>Booked revenue <b>${moneyCell(g.bookedRevenue)}</b></span>
          <span>Collected revenue <b>${esc(usd(g.collectedRevenueCents))}</b></span>
        </div>${extra}</div>`;
    return `
      <div class="pa-group-label">Campaigns · platform spend with campaign-deterministic outcomes only</div>
      ${data.campaigns.length ? `<table class="pa-table"><thead><tr><th>Campaign</th><th>Spend</th><th>Clicks</th><th>Leads</th><th>Booked</th><th>Booked rev.</th><th>Collected</th><th>CAC</th><th>Booked ROAS</th><th>Collected ROAS</th></tr></thead><tbody>${rows}</tbody></table>`
        : '<p class="pa-note">No platform campaigns in this range.</p>'}
      ${data.campaignLevelAttributionAvailable ? '' : '<p class="pa-note">No outcome carries a stored Google campaign id, so campaign-level business value is unavailable. It is shown at channel level below and is never allocated across campaigns.</p>'}
      ${block(data.channelLevelOnly.label, '', data.channelLevelOnly)}
      ${data.inferred.subjects ? block(data.inferred.label, 'inferred', data.inferred) : ''}
      ${data.campaignIdNotInPlatformEvidence.subjects ? block('Campaign id not in platform evidence for this range', '', data.campaignIdNotInPlatformEvidence, `<p class="pa-note">${esc(data.campaignIdNotInPlatformEvidence.campaignIds.join(', '))}</p>`) : ''}`;
  }

  function stagePath(row) {
    const steps = ['captured', 'qualified', 'quoted', 'booked', 'completed', 'paid']
      .filter((s) => row.stages[s] && row.stages[s].reached)
      .map((s) => {
        const st = row.stages[s];
        const cls = st.evidence === 'OBSERVED' ? 'observed' : 'derived';
        return `<span class="step ${cls}" title="${esc(EVIDENCE_LABEL[st.evidence] || '')}${st.at ? ` · ${esc(st.at.slice(0, 10))}` : ''}">${esc(STAGE_LABEL[s])}</span>`;
      });
    const source = `<span class="step source">${esc(row.acquisitionSource === 'google_ads' ? 'Google Ads' : row.acquisitionSource)}</span>`;
    return `<span class="pa-path">${[source, ...steps].join('<span class="arrow">→</span>')}</span>`;
  }

  function renderLedger(data) {
    if (!data.rows.length) return '<p class="pa-note">No first-party outcomes recorded yet.</p>';
    const scopeCls = (s) => (s.includes('inferred') ? 'inferred' : s === 'unattributed' ? 'unattributed' : '');
    return `
      <div class="pa-ledger-row head"><span>Customer</span><span>Attribution path</span><span class="m">Booked</span><span class="m">Completed</span><span class="m">Collected</span><span class="m">Effective</span></div>
      ${data.rows.map((r, i) => `
        <div class="pa-ledger-row" data-ledger-index="${i}" tabindex="0" role="button" aria-label="Evidence for ${esc(r.label)}">
          <span><strong>${esc(r.label)}</strong><br><span class="pa-scope ${scopeCls(r.attributionScope)}">${esc(SCOPE_LABEL[r.attributionScope] || r.attributionScope)}</span></span>
          ${stagePath(r)}
          <span class="m">${moneyCell(r.bookedValue)}</span>
          <span class="m">${moneyCell(r.completedValue)}</span>
          <span class="m">${r.collectedValue.status === 'UNKNOWN' ? 'Unknown' : moneyCell(r.collectedValue)}</span>
          <span class="m">${esc(r.effectiveDate || '—')}<br><span class="pa-note">${esc(r.lifecycle)}</span></span>
        </div>`).join('')}`;
  }

  const RENDERERS = {
    performance_strip: renderStrip,
    acquisition_funnel: renderFunnel,
    spend_vs_business_value: renderSpendValue,
    campaign_attribution_performance: renderCampaigns,
    outcome_ledger: renderLedger,
  };

  function renderObservations(list) {
    return (list || []).map((o) => `<div class="pa-obs">${esc(o.statement)}<small>Read-only observation · from structured evidence</small></div>`).join('');
  }

  // ---- browser wiring ----------------------------------------------------

  function boot(doc) {
    const $ = (id) => doc.getElementById(id);
    const state = { workspace: null, query: { days: 30 } };
    const layoutKey = () => `penny-acq-layout:${state.workspace ? state.workspace.tenantId : 'none'}`;
    const loadLayout = () => { try { return JSON.parse(root.localStorage.getItem(layoutKey())) || {}; } catch (_) { return {}; } };
    const saveLayout = (layout) => { try { root.localStorage.setItem(layoutKey(), JSON.stringify(layout)); } catch (_) { /* ignore */ } };
    const tooltip = $('paTooltip');
    const showTip = (html, ev) => { tooltip.innerHTML = html; tooltip.hidden = false; tooltip.style.left = `${ev.clientX + 14}px`; tooltip.style.top = `${ev.clientY + 14}px`; };
    const hideTip = () => { tooltip.hidden = true; };

    function openDrill(title, pairs) {
      $('paDrillTitle').textContent = title;
      $('paDrillBody').innerHTML = `<dl>${pairs.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v == null || v === '' ? '—' : v)}</dd>`).join('')}</dl>`;
      $('paDrill').hidden = false;
    }

    function stageDrill(stage) {
      const s = state.workspace.objects.find((o) => o.type === 'acquisition_funnel').data.stages.find((x) => x.stage === stage);
      const pairs = [['Stage', STAGE_LABEL[stage]], ['Source', SOURCE_LABEL[s.source]], ['Event system', s.eventSystem],
        ['Value', s.value == null ? 'Unavailable' : s.value]];
      if (s.evidence) {
        pairs.push(['Observed', s.evidence.observed], ['Derived from confirmed outcome', s.evidence.derivedFromConfirmedOutcome],
          ['Derived from later state', s.evidence.derivedFromLaterState], ['Inferred attribution (excluded)', s.inferredAttributionCount]);
      }
      return pairs;
    }

    function wireObject(el, obj) {
      if (obj.type === 'acquisition_funnel') {
        el.querySelectorAll('.pa-funnel-row').forEach((rowEl) => {
          const stage = rowEl.dataset.stage;
          rowEl.addEventListener('mousemove', (ev) => showTip(stageDrill(stage).map(([k, v]) => `${esc(k)}: <b>${esc(v)}</b>`).join('<br>'), ev));
          rowEl.addEventListener('mouseleave', hideTip);
          const open = () => openDrill(`Funnel · ${STAGE_LABEL[stage]}`, stageDrill(stage));
          rowEl.addEventListener('click', open);
          rowEl.addEventListener('keydown', (ev) => { if (ev.key === 'Enter' || ev.key === ' ') { ev.preventDefault(); open(); } });
        });
      }
      if (obj.type === 'spend_vs_business_value') {
        const svg = el.querySelector('svg');
        const hit = el.querySelector('.pa-hit');
        const cross = el.querySelector('.pa-crosshair');
        const pts = obj.data.points;
        if (svg && hit && pts.length) {
          hit.addEventListener('mousemove', (ev) => {
            const box = svg.getBoundingClientRect();
            const vb = svg.viewBox.baseVal;
            const sx = ((ev.clientX - box.left) / box.width) * vb.width;
            const L = 52; const plotW = vb.width - 52 - 120;
            const i = Math.max(0, Math.min(pts.length - 1, Math.round(((sx - L) / plotW) * (pts.length - 1))));
            const px = L + (pts.length <= 1 ? 0 : (i / (pts.length - 1)) * plotW);
            cross.setAttribute('x1', px); cross.setAttribute('x2', px); cross.setAttribute('visibility', 'visible');
            const p = pts[i];
            showTip(`<b>${esc(p.bucketStart)}</b><br>Spend: ${p.spendCents == null ? 'Unavailable' : esc(usd(p.spendCents))}<br>Booked: ${esc(usd(p.bookedRevenueCents))}<br>Collected: ${esc(usd(p.collectedRevenueCents))}`, ev);
          });
          hit.addEventListener('mouseleave', () => { cross.setAttribute('visibility', 'hidden'); hideTip(); });
        }
      }
      if (obj.type === 'outcome_ledger') {
        el.querySelectorAll('[data-ledger-index]').forEach((rowEl) => {
          const r = obj.data.rows[Number(rowEl.dataset.ledgerIndex)];
          const open = () => {
            const cp = r.provenance.clickProvenance || {};
            const stages = ['captured', 'qualified', 'quoted', 'booked', 'completed', 'paid']
              .filter((s) => r.stages[s].reached)
              .map((s) => [STAGE_LABEL[s], `${r.stages[s].at ? r.stages[s].at.slice(0, 10) : 'date unknown'} · ${EVIDENCE_LABEL[r.stages[s].evidence]} · ${r.stages[s].source}`]);
            openDrill(r.label, [
              ['Acquisition source', r.acquisitionSource], ['Attribution scope', SCOPE_LABEL[r.attributionScope]],
              ['Attribution status', r.attributionStatus], ['Campaign', r.campaignName || r.campaignId || 'Not proven'],
              ['Campaign evidence', r.provenance.campaignEvidence],
              ['Google click id', [cp.gclidPresent && 'gclid', cp.gbraidPresent && 'gbraid', cp.wbraidPresent && 'wbraid'].filter(Boolean).join(', ') || 'none recorded'],
              ['Landing page', cp.landingPagePath], ['Captured at', cp.capturedAt], ['Attribution basis', cp.attributionBasis],
              ...stages,
              ['Booked value', moneyCell(r.bookedValue)], ['Completed value', moneyCell(r.completedValue)],
              ['Collected value', r.collectedValue.status === 'UNKNOWN' ? 'Unknown' : moneyCell(r.collectedValue)],
              ['Prospect', r.prospectId], ['Opportunities', r.provenance.refs.opportunityIds.join(', ')],
              ['Revenue jobs', r.provenance.refs.jobIds.join(', ')], ['Outcome records', r.provenance.refs.outcomeIds.join(', ')],
              ['Outcome receipts', r.provenance.refs.receiptIds.join(', ')],
            ]);
          };
          rowEl.addEventListener('click', open);
          rowEl.addEventListener('keydown', (ev) => { if (ev.key === 'Enter' || ev.key === ' ') { ev.preventDefault(); open(); } });
        });
      }
    }

    function renderField() {
      const ws = state.workspace;
      const layout = loadLayout();
      const field = $('paField');
      field.innerHTML = '';
      $('paObservations').innerHTML = renderObservations(ws.objects.find((o) => o.type === 'penny_observations').data.observations);
      const objects = orderObjects(ws.objects.filter((o) => RENDERERS[o.type]), layout);
      for (const obj of objects) {
        const el = doc.createElement('section');
        el.className = 'pa-object';
        el.dataset.objectId = obj.id;
        el.dataset.objectType = obj.type;
        if (HALF_OBJECTS.has(obj.id)) el.dataset.size = 'half';
        if ((layout.collapsed || []).includes(obj.id)) el.classList.add('is-collapsed');
        if ((layout.pinned || []).includes(obj.id)) el.classList.add('is-pinned');
        el.draggable = true;
        el.innerHTML = `<header><span class="pa-handle" aria-hidden="true">⠿</span><h2>${esc(obj.title)}</h2>
          <button type="button" data-act="up" aria-label="Move ${esc(obj.title)} earlier">↑</button>
          <button type="button" data-act="down" aria-label="Move ${esc(obj.title)} later">↓</button>
          <button type="button" data-act="pin" aria-pressed="${el.classList.contains('is-pinned')}">Pin</button>
          <button type="button" data-act="collapse" aria-expanded="${!el.classList.contains('is-collapsed')}">${el.classList.contains('is-collapsed') ? 'Expand' : 'Collapse'}</button></header>
          <div class="pa-body">${RENDERERS[obj.type](obj.data)}</div>`;
        field.appendChild(el);
        wireObject(el, obj);
      }
    }

    function currentOrder() { return [...doc.querySelectorAll('.pa-object')].map((el) => el.dataset.objectId); }
    function mutateLayout(fn) { const layout = loadLayout(); fn(layout); layout.order = layout.order || currentOrder(); saveLayout(layout); renderField(); }

    $('paField').addEventListener('click', (ev) => {
      const btn = ev.target.closest('button[data-act]');
      if (!btn) return;
      const id = btn.closest('.pa-object').dataset.objectId;
      mutateLayout((layout) => {
        const toggle = (key) => { const set = new Set(layout[key] || []); if (set.has(id)) set.delete(id); else set.add(id); layout[key] = [...set]; };
        if (btn.dataset.act === 'pin') toggle('pinned');
        if (btn.dataset.act === 'collapse') toggle('collapsed');
        if (btn.dataset.act === 'up' || btn.dataset.act === 'down') {
          const order = currentOrder(); const i = order.indexOf(id); const j = btn.dataset.act === 'up' ? i - 1 : i + 1;
          if (j >= 0 && j < order.length) { [order[i], order[j]] = [order[j], order[i]]; }
          layout.order = order;
        }
      });
    });
    let dragId = null;
    $('paField').addEventListener('dragstart', (ev) => { const el = ev.target.closest('.pa-object'); if (!el) return; dragId = el.dataset.objectId; el.classList.add('is-dragging'); });
    $('paField').addEventListener('dragover', (ev) => { const el = ev.target.closest('.pa-object'); if (!el || !dragId) return; ev.preventDefault(); doc.querySelectorAll('.is-drop-target').forEach((x) => x.classList.remove('is-drop-target')); el.classList.add('is-drop-target'); });
    $('paField').addEventListener('drop', (ev) => {
      const el = ev.target.closest('.pa-object'); if (!el || !dragId) return; ev.preventDefault();
      const order = currentOrder().filter((x) => x !== dragId); order.splice(order.indexOf(el.dataset.objectId), 0, dragId);
      dragId = null; mutateLayout((layout) => { layout.order = order; });
    });
    $('paField').addEventListener('dragend', () => { dragId = null; doc.querySelectorAll('.is-dragging,.is-drop-target').forEach((x) => x.classList.remove('is-dragging', 'is-drop-target')); });

    $('paDrillClose').addEventListener('click', () => { $('paDrill').hidden = true; });
    doc.addEventListener('keydown', (ev) => { if (ev.key === 'Escape') $('paDrill').hidden = true; });
    $('paReset').addEventListener('click', () => { try { root.localStorage.removeItem(layoutKey()); } catch (_) { /* ignore */ } if (state.workspace) renderField(); });

    const THEME_KEY = 'pulseforge-theme';
    const applyTheme = (theme) => { doc.body.classList.toggle('theme-dark', theme === 'dark'); $('paTheme').setAttribute('aria-pressed', String(theme === 'dark')); };
    try { applyTheme(root.localStorage.getItem(THEME_KEY) === 'dark' ? 'dark' : 'warm'); } catch (_) { applyTheme('warm'); }
    $('paTheme').addEventListener('click', () => { const next = doc.body.classList.contains('theme-dark') ? 'warm' : 'dark'; try { root.localStorage.setItem(THEME_KEY, next); } catch (_) { /* ignore */ } applyTheme(next); });

    doc.querySelectorAll('.pa-presets button').forEach((btn) => btn.addEventListener('click', () => {
      doc.querySelectorAll('.pa-presets button').forEach((b) => b.setAttribute('aria-pressed', String(b === btn)));
      state.query = { days: Number(btn.dataset.days) };
      load();
    }));
    $('paApply').addEventListener('click', () => {
      const start = $('paStart').value; const end = $('paEnd').value;
      if (!start || !end) return;
      doc.querySelectorAll('.pa-presets button').forEach((b) => b.setAttribute('aria-pressed', 'false'));
      state.query = { start, end };
      load();
    });

    async function load() {
      $('paStatus').textContent = 'Loading acquisition evidence…';
      const params = new URLSearchParams(root.location.search);
      for (const [k, v] of Object.entries(state.query)) params.set(k, v);
      if (!state.query.start) { params.delete('start'); params.delete('end'); }
      if (!state.query.days) params.delete('days');
      try {
        const res = await root.fetch(`/api/v1/penny/acquisition-workspace?${params}`, { credentials: 'same-origin' });
        const body = await res.json();
        if (!res.ok) throw new Error(body.message || body.error || `HTTP ${res.status}`);
        state.workspace = body;
        $('paStart').value = body.window.start; $('paEnd').value = body.window.end;
        $('paWindow').textContent = `${body.window.start} → ${body.window.end} · ${body.window.days} days · Google Ads ${body.platform.availability.toLowerCase()}`;
        $('paStatus').textContent = '';
        renderField();
      } catch (err) {
        $('paStatus').textContent = `Penny could not load acquisition evidence: ${err.message}`;
      }
    }
    load();
  }

  const api = { orderObjects, renderStrip, renderFunnel, renderSpendValue, renderCampaigns, renderLedger, renderObservations, usd };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  root.PennyAcquisitionWorkspace = api;
  if (root.document && root.document.getElementById && root.document.getElementById('paField')) {
    if (root.document.readyState === 'loading') root.document.addEventListener('DOMContentLoaded', () => boot(root.document));
    else boot(root.document);
  }
}(typeof window !== 'undefined' ? window : globalThis));
