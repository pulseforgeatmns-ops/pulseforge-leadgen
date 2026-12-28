'use strict';

/**
 * SPEC-097 / SPEC-097A / SPEC-097B / SPEC-097C / SPEC-097D Living Command Deck.
 * Render-only consumer of model.spatialOverview from CommandDeckModel.
 * Motion communicates intelligence state — it does not decorate the interface.
 * SPEC-097B: presentation-only spatial composition (orbit, halo, protected zone).
 * SPEC-097C: Max is intelligence, not a card — restrained presence + judgment-only motion.
 * SPEC-097D: final spatial calibration — Max contrast, connection intensity, urgent proximity.
 */

(function () {
  const PRIORITY_LABELS = Object.freeze({
    monitored: 'Monitored',
    normal: 'Normal',
    elevated: 'Elevated',
    urgent: 'Urgent',
  });

  const PRIORITY_RANK = Object.freeze({
    monitored: 0,
    normal: 1,
    elevated: 2,
    urgent: 3,
  });

  const SLOT_POSITIONS = Object.freeze({
    top: { tx: 0, ty: -1 },
    left: { tx: -1, ty: 0 },
    right: { tx: 1, ty: 0 },
    bottom: { tx: 0, ty: 1 },
  });

  const ELEVATION_MS = 900;
  const SETTLE_MS = 1100;
  const JUDGMENT_MS = 1000;
  const CALIBRATE_SETTLE_MS = 1400;
  const HALO_EXTENT_PX = 8;
  const PROTECTED_GAP_PX = 12;
  const NODE_ESTIMATE = Object.freeze({ w: 124, h: 124 });

  /** Desktop center-to-center band targets. Urgent is 24px closer than 097B (SPEC-097D). */
  const BAND_DESKTOP = Object.freeze({
    monitored: 280,
    normal: 235,
    elevated: 178,
    urgent: 116,
  });

  /** @type {object|null} */
  let activeOverview = null;
  /** @type {string|null} */
  let activeDomainId = null;
  /** @type {boolean} */
  let listView = false;
  /** @type {Map<string, HTMLElement>} */
  let nodeByDomain = new Map();
  /** @type {Set<string>} */
  let signaledTransitions = new Set();
  /** @type {number|null} */
  let judgmentTimer = null;
  /** @type {string|null} */
  let lastMaxSignature = null;
  /** @type {{ domainId: string, newState: string, from: string }|null} */
  let pendingCalibration = null;
  /** @type {number|null} */
  let calibrationTimer = null;
  // Presentation state lives in this existing canvas controller. Canonical
  // records remain server-owned and are never copied into browser storage.
  let canonicalProjection = null;
  let canonicalTenant = null;
  let canonicalScope = null;
  let canonicalState = null;
  let companyDetail = null;
  // Dormant Max navigation boundary. Live session binding is intentionally absent.
  let canonicalNavigationIdentity = null;
  let suppressCanonicalClick = false;

  const handlers = {
    onDiscussMax: null,
    onOpenMission: null,
    onOpenSketchStudio: null,
    onReviewRecommendation: null,
    onAskMax: null,
    escapeHtml: null,
    prefersReducedMotion: null,
  };

  const els = {};

  function bindElements() {
    els.deck = document.getElementById('cdSpatialDeck');
    els.orbit = document.getElementById('cdSpatialOrbit');
    els.canvas = document.getElementById('cdSpatialCanvas');
    els.connections = document.getElementById('cdIntelConnections');
    els.maxHeadline = document.getElementById('cdSpatialMaxHeadline');
    els.maxSubline = document.getElementById('cdSpatialMaxSubline');
    els.list = document.getElementById('cdSpatialList');
    els.viewToggle = document.getElementById('cdViewToggle');
    els.unseenBanner = document.getElementById('cdUnseenBanner');
    els.drawer = document.getElementById('cdDomainDrawer');
    els.drawerTitle = document.getElementById('cdDomainDrawerTitle');
    els.drawerEyebrow = document.getElementById('cdDomainDrawerEyebrow');
    els.drawerBody = document.getElementById('cdDomainDrawerBody');
    els.drawerDiscuss = document.getElementById('cdDomainDiscussMax');
    els.drawerReview = document.getElementById('cdDomainReviewContent');
    els.drawerOpen = document.getElementById('cdDomainOpenWorkspace');
    els.explain = document.getElementById('cdPriorityExplain');
    els.explainBody = document.getElementById('cdPriorityExplainBody');
    els.recentSelect = document.getElementById('cdRecentConversations');
    els.askInput = document.getElementById('cdAskInput');
    els.canonical = document.getElementById('cdCanonicalLayer');
    els.modes = document.getElementById('cdWorkspaceModes');
    els.pin = document.getElementById('cdWorkspacePin');
    els.lock = document.getElementById('cdWorkspaceLock');
  }

  function esc(value) {
    return handlers.escapeHtml
      ? handlers.escapeHtml(value)
      : String(value == null ? '' : value);
  }

  function reducedMotion() {
    return handlers.prefersReducedMotion ? handlers.prefersReducedMotion() : false;
  }

  function orbitRadius() {
    const layout = computeFieldLayout();
    return layout && layout.bands ? layout.bands.normal : BAND_DESKTOP.normal;
  }

  function scaleForPriority(priority) {
    const map = { urgent: 1.08, elevated: 1.04, normal: 1, monitored: 0.9 };
    return map[priority] || 1;
  }

  function readCssLength(name, fallback) {
    const root = getComputedStyle(document.documentElement);
    const val = root.getPropertyValue(name).trim();
    if (val.endsWith('px')) {
      const n = Number.parseFloat(val);
      if (Number.isFinite(n)) return n;
    }
    return fallback;
  }

  /**
   * Viewport-aware priority bands with a protected Max zone.
   * Invariant: monitored > normal > elevated > urgent > protected halo + gap.
   */
  function computeFieldLayout() {
    const orbit = els.orbit ? els.orbit.getBoundingClientRect() : { width: 960, height: 700 };
    const maxEl = document.getElementById('cdSpatialMax');
    const maxRect = maxEl
      ? maxEl.getBoundingClientRect()
      : { width: 200, height: 128 };

    const halfW = Math.max(orbit.width / 2, 1);
    const halfH = Math.max(orbit.height / 2, 1);
    const protectedRx = maxRect.width / 2 + HALO_EXTENT_PX;
    const protectedRy = maxRect.height / 2 + HALO_EXTENT_PX;
    const gap = readCssLength('--cd-protected-gap', PROTECTED_GAP_PX);

    const desktop = {
      monitored: readCssLength('--cd-band-monitored', BAND_DESKTOP.monitored),
      normal: readCssLength('--cd-band-normal', BAND_DESKTOP.normal),
      elevated: readCssLength('--cd-band-elevated', BAND_DESKTOP.elevated),
      urgent: readCssLength('--cd-band-urgent', BAND_DESKTOP.urgent),
    };

    const nodeClear = Math.max(NODE_ESTIMATE.w, NODE_ESTIMATE.h) / 2 + 10;
    const usable = Math.min(halfW, halfH) - nodeClear;
    const scale = Math.min(1, Math.max(0.58, usable / desktop.monitored));

    // Floor the urgent band on the tighter (vertical) clearance so a bottom/top
    // urgent domain can occupy the urgent band. Horizontal slots still clamp in
    // offsetForDomain via the larger protectedRx.
    const minUrgent = Math.min(
      protectedRx + NODE_ESTIMATE.w / 2 + gap,
      protectedRy + NODE_ESTIMATE.h / 2 + gap
    );

    const bands = {
      urgent: Math.max(desktop.urgent * scale, minUrgent),
      elevated: desktop.elevated * scale,
      normal: desktop.normal * scale,
      monitored: desktop.monitored * scale,
    };

    const bandGap = Math.max(24 * scale, 18);
    bands.elevated = Math.max(bands.elevated, bands.urgent + bandGap);
    bands.normal = Math.max(bands.normal, bands.elevated + bandGap * 1.15);
    bands.monitored = Math.max(bands.monitored, bands.normal + bandGap);

    const maxFit = Math.min(halfW, halfH) - nodeClear;
    if (bands.monitored > maxFit && maxFit > bands.urgent + bandGap * 3) {
      const extra = bands.monitored - bands.urgent;
      const fitExtra = maxFit - bands.urgent;
      const s = fitExtra / extra;
      bands.elevated = bands.urgent + (bands.elevated - bands.urgent) * s;
      bands.normal = bands.urgent + (bands.normal - bands.urgent) * s;
      bands.monitored = bands.urgent + (bands.monitored - bands.urgent) * s;
    }

    return {
      halfW,
      halfH,
      protectedRx,
      protectedRy,
      gap,
      bands,
      scale,
      maxRect,
      orbit,
    };
  }

  function offsetForDomain(domain, layout, nodeRect) {
    const pos = domain.position || {};
    const slot = SLOT_POSITIONS[pos.slot] || SLOT_POSITIONS.top;
    const priority = domain.priority || 'normal';
    let dist = layout.bands[priority] || layout.bands.normal;

    const nw = (nodeRect && nodeRect.width) || NODE_ESTIMATE.w;
    const nh = (nodeRect && nodeRect.height) || NODE_ESTIMATE.h;
    const prot =
      slot.tx !== 0
        ? layout.protectedRx + nw / 2 + layout.gap
        : layout.protectedRy + nh / 2 + layout.gap;
    dist = Math.max(dist, prot);

    const maxDist =
      slot.tx !== 0 ? layout.halfW - nw / 2 - 8 : layout.halfH - nh / 2 - 8;
    if (maxDist > prot) dist = Math.min(dist, maxDist);

    return { x: slot.tx * dist, y: slot.ty * dist, dist };
  }

  /**
   * Max communicates aggregate intelligence state — never domain activity counts.
   */
  function synthesizeMaxCopy(overview) {
    const domains = (overview && overview.domains) || [];
    const areaCount = domains.length;
    const attention = domains.filter(
      (d) => d.priority === 'urgent' || d.priority === 'elevated'
    );
    const n = attention.length;

    let headline;
    let subline;

    if (n === 0) {
      headline = 'Briefing current';
      subline = areaCount
        ? `Watching ${areaCount} area${areaCount === 1 ? '' : 's'}`
        : '';
    } else {
      headline = areaCount
        ? `Watching ${areaCount} area${areaCount === 1 ? '' : 's'}`
        : 'Briefing current';
      subline =
        n === 1 ? '1 area needs your attention' : `${n} areas need your attention`;
    }

    return { headline, subline };
  }

  function nodeSummaryText(domain) {
    const lines = (domain.summary && domain.summary.lines) || [];
    const compressed = (domain.summary && domain.summary.compressed) || '';
    const compact = compressed
      .split(' · ')
      .filter((part) => part && !/historical|contained/i.test(part))
      .slice(0, 2)
      .join(' · ');

    if (domain.priority === 'normal' || domain.priority === 'monitored') {
      return (lines[0] || compact || compressed).trim();
    }
    return (compact || lines[0] || compressed).trim();
  }

  function ellipseEdge(cx, cy, rx, ry, tx, ty) {
    const dx = tx - cx;
    const dy = ty - cy;
    const len = Math.hypot(dx, dy) || 1;
    const nx = dx / len;
    const ny = dy / len;
    const denom = Math.sqrt((nx * nx) / (rx * rx) + (ny * ny) / (ry * ry)) || 1;
    const t = 1 / denom;
    return { x: cx + nx * t, y: cy + ny * t };
  }

  function rectEdge(cx, cy, halfW, halfH, fromX, fromY) {
    const dx = cx - fromX;
    const dy = cy - fromY;
    if (dx === 0 && dy === 0) return { x: cx, y: cy };
    const px = dx === 0 ? Infinity : halfW / Math.abs(dx);
    const py = dy === 0 ? Infinity : halfH / Math.abs(dy);
    const t = Math.min(px, py);
    return { x: cx - dx * t, y: cy - dy * t };
  }

  function isElevationTransition(transition) {
    if (!transition) return false;
    const prev = PRIORITY_RANK[transition.previousState] ?? 1;
    const next = PRIORITY_RANK[transition.newState] ?? 1;
    return next > prev;
  }

  function isDeElevationTransition(transition) {
    if (!transition) return false;
    const prev = PRIORITY_RANK[transition.previousState] ?? 1;
    const next = PRIORITY_RANK[transition.newState] ?? 1;
    return next < prev;
  }

  /**
   * @param {object} overview - spatialOverview from CommandDeckModel
   */
  function render(overview) {
    if (!els.deck) bindElements();
    if (!overview || !els.deck) return false;

    activeOverview = overview;
    els.deck.hidden = false;

    renderMaxAnchor(overview);
    renderDomains(overview.domains || []);
    renderConnections(overview.domains || []);
    requestAnimationFrame(() => {
      if (activeOverview === overview && !listView) {
        renderConnections(overview.domains || []);
      }
    });
    renderListFallback(overview.listFallback || overview.domains || []);
    renderUnseenBanner(overview.unseenChanges || []);
    updateAskPlaceholder(overview.maxAnchor, activeDomainId);
    renderRecentConversations();
    syncViewVisibility();
    maybeRespondToJudgment(overview);
    scheduleCalibrationPreview();

    if (window.matchMedia('(max-width: 640px)').matches) {
      setListView(true, { silent: true });
    }

    return true;
  }

  function renderMaxAnchor(overview) {
    const copy = synthesizeMaxCopy(overview);
    const max = document.getElementById('cdSpatialMax');
    if (max) max.dataset.attention = String((overview.domains || [])
      .some(domain => domain.priority === 'urgent' || domain.priority === 'elevated'));
    if (els.maxHeadline) {
      els.maxHeadline.textContent = copy.headline || 'Max';
    }
    if (els.maxSubline) {
      els.maxSubline.textContent = copy.subline || '';
      els.maxSubline.hidden = !copy.subline;
    }
  }

  function updateAskPlaceholder(anchor, domainId) {
    if (!els.askInput) return;
    const domain = domainId ? findDomain(domainId) : null;
    if (domain) {
      els.askInput.placeholder = `Ask Max about ${domain.label}…`;
      return;
    }
    if (anchor && anchor.askPlaceholder) {
      els.askInput.placeholder = anchor.askPlaceholder;
      return;
    }
    els.askInput.placeholder = 'Ask Max…';
  }

  function buildNodeAriaLabel(domain) {
    const parts = [
      domain.label,
      PRIORITY_LABELS[domain.priority] || domain.priority,
      domain.summary && domain.summary.compressed,
    ].filter(Boolean);
    if (domain.transition) {
      parts.push(`Priority changed to ${PRIORITY_LABELS[domain.transition.newState] || domain.transition.newState}`);
    }
    if (domain.intelligence && domain.intelligence.active) {
      parts.push('New intelligence');
    }
    return parts.join('. ');
  }

  function renderDomains(domains) {
    if (!els.orbit) return;

    const layout = computeFieldLayout();
    const seen = new Set();

    for (const domain of domains) {
      seen.add(domain.id);
      let node = nodeByDomain.get(domain.id);
      const isNew = !node;
      if (!node) {
        node = document.createElement('button');
        node.type = 'button';
        node.dataset.domainId = domain.id;
        node.addEventListener('click', () => openDomainDrawer(domain.id));
        els.orbit.appendChild(node);
        nodeByDomain.set(domain.id, node);
      }

      node.className = buildNodeClasses(domain) + (isNew ? ' cd-spatial-node-placing' : '');
      node.setAttribute('aria-label', buildNodeAriaLabel(domain));

      const measured = isNew ? null : node.getBoundingClientRect();
      const offset = offsetForDomain(domain, layout, measured);
      node.style.setProperty('--cd-node-x', `${offset.x}px`);
      node.style.setProperty('--cd-node-y', `${offset.y}px`);
      node.style.setProperty('--cd-node-scale', String(scaleForPriority(domain.priority)));

      const priorityLabel = PRIORITY_LABELS[domain.priority] || domain.priority;
      const showPriorityLabel =
        domain.priority === 'urgent' ||
        domain.priority === 'elevated' ||
        domain.priority === 'monitored';

      node.innerHTML = `
        <span class="cd-spatial-node-label">${esc(domain.label)}</span>
        ${showPriorityLabel ? `<span class="cd-spatial-node-priority">${esc(priorityLabel)}</span>` : ''}
        <span class="cd-spatial-node-summary">${esc(nodeSummaryText(domain))}</span>
        ${domain.transition && isElevationTransition(domain.transition)
          ? `<span class="cd-spatial-node-badge">↑ ${esc(PRIORITY_LABELS[domain.transition.newState] || domain.transition.newState).toUpperCase()} BY MAX</span>`
          : ''}
        ${domain.intelligence && domain.intelligence.active ? '<span class="cd-spatial-node-glow" aria-hidden="true"></span>' : ''}
      `;

      applyTransitionAnimation(node, domain);
      if (isNew) {
        requestAnimationFrame(() => node.classList.remove('cd-spatial-node-placing'));
      }
    }

    nodeByDomain.forEach((node, id) => {
      if (seen.has(id)) return;
      node.remove();
      nodeByDomain.delete(id);
    });

    // Second pass: enforce protected zone with measured node geometry.
    const refined = computeFieldLayout();
    for (const domain of domains) {
      const node = nodeByDomain.get(domain.id);
      if (!node) continue;
      const offset = offsetForDomain(domain, refined, node.getBoundingClientRect());
      node.style.setProperty('--cd-node-x', `${offset.x}px`);
      node.style.setProperty('--cd-node-y', `${offset.y}px`);
    }
  }

  function applyTransitionAnimation(node, domain) {
    if (reducedMotion() || !domain.transition) return;
    const sig = `${domain.transition.previousState}:${domain.transition.newState}:${domain.transition.changedAt || ''}`;
    if (node.dataset.transitionSig === sig) return;
    node.dataset.transitionSig = sig;

    if (isElevationTransition(domain.transition)) {
      node.classList.add('cd-spatial-node-elevating');
      window.setTimeout(() => node.classList.remove('cd-spatial-node-elevating'), ELEVATION_MS + 200);
    } else if (isDeElevationTransition(domain.transition)) {
      node.classList.add('cd-spatial-node-settling');
      window.setTimeout(() => node.classList.remove('cd-spatial-node-settling'), SETTLE_MS + 200);
    }
  }

  function buildNodeClasses(domain) {
    const classes = ['cd-spatial-node', `cd-priority-${domain.priority || 'normal'}`];
    if (domain.intelligence && domain.intelligence.active) {
      classes.push('cd-intelligence-active');
    }
    if (domain.priority === 'monitored') classes.push('cd-spatial-node-muted');
    if (activeDomainId === domain.id) classes.push('cd-spatial-node-focused');
    return classes.join(' ');
  }

  function renderConnections(domains) {
    if (!els.connections || !els.orbit) return;

    const svg = els.connections;
    svg.innerHTML = '';

    const canvasRect = els.canvas
      ? els.canvas.getBoundingClientRect()
      : els.orbit.getBoundingClientRect();
    const orbitRect = els.orbit.getBoundingClientRect();
    if (!orbitRect.width) return;

    svg.setAttribute('viewBox', `0 0 ${orbitRect.width} ${orbitRect.height}`);
    svg.setAttribute('width', String(orbitRect.width));
    svg.setAttribute('height', String(orbitRect.height));
    svg.style.left = `${orbitRect.left - canvasRect.left}px`;
    svg.style.top = `${orbitRect.top - canvasRect.top}px`;
    svg.style.width = `${orbitRect.width}px`;
    svg.style.height = `${orbitRect.height}px`;

    const maxEl = document.getElementById('cdSpatialMax');
    const maxRect = maxEl ? maxEl.getBoundingClientRect() : orbitRect;
    const cx = maxRect.left + maxRect.width / 2 - orbitRect.left;
    const cy = maxRect.top + maxRect.height / 2 - orbitRect.top;
    const haloRx = maxRect.width / 2 + HALO_EXTENT_PX;
    const haloRy = maxRect.height / 2 + HALO_EXTENT_PX;

    for (const domain of domains) {
      const node = nodeByDomain.get(domain.id);
      if (!node) continue;
      const nr = node.getBoundingClientRect();
      const nx = nr.left + nr.width / 2 - orbitRect.left;
      const ny = nr.top + nr.height / 2 - orbitRect.top;

      const start = ellipseEdge(cx, cy, haloRx, haloRy, nx, ny);
      const end = rectEdge(nx, ny, nr.width / 2, nr.height / 2, cx, cy);

      const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      const d = `M ${start.x.toFixed(1)} ${start.y.toFixed(1)} L ${end.x.toFixed(1)} ${end.y.toFixed(1)}`;
      path.setAttribute('d', d);
      path.setAttribute('id', `cd-conn-${domain.id}`);
      path.classList.add('cd-intel-conn');

      const priority = domain.priority || 'normal';
      if (PRIORITY_RANK[priority] != null) {
        path.classList.add(`cd-intel-conn-${priority}`);
      }

      const isActive =
        domain.priority === 'urgent' ||
        (domain.transition && isElevationTransition(domain.transition)) ||
        (domain.intelligence && domain.intelligence.active) ||
        activeDomainId === domain.id;

      if (isActive) path.classList.add('cd-intel-conn-active');

      svg.appendChild(path);

      if (domain.transition && isElevationTransition(domain.transition) && !reducedMotion()) {
        const key = `${domain.id}:${domain.transition.previousState}:${domain.transition.newState}:${domain.transition.changedAt || ''}`;
        if (!signaledTransitions.has(key)) {
          signaledTransitions.add(key);
          emphasizeConnection(domain.id);
        }
      }
    }
  }

  function emphasizeConnection(domainId) {
    if (!els.connections || !domainId) return;
    const path = els.connections.querySelector(`#cd-conn-${domainId}`);
    if (!path) return;
    path.classList.add('cd-intel-conn-judgment');
    window.setTimeout(() => {
      if (!path.isConnected) return;
      path.classList.remove('cd-intel-conn-judgment');
      if (activeDomainId !== domainId) {
        const domain = findDomain(domainId);
        if (!domain || domain.priority !== 'urgent') {
          path.classList.remove('cd-intel-conn-active');
        }
      }
    }, JUDGMENT_MS);
  }

  function respondToJudgment(domainId) {
    if (listView) return;
    const max = document.getElementById('cdSpatialMax');
    const canvas = els.canvas;
    if (!max) return;

    if (judgmentTimer) {
      window.clearTimeout(judgmentTimer);
      judgmentTimer = null;
    }

    max.classList.remove('cd-max-signaling');
    if (canvas) canvas.classList.remove('cd-field-responding');
    void max.offsetWidth;

    if (reducedMotion()) {
      emphasizeConnection(domainId);
      return;
    }

    max.classList.add('cd-max-signaling');
    if (canvas) canvas.classList.add('cd-field-responding');
    emphasizeConnection(domainId);

    judgmentTimer = window.setTimeout(() => {
      max.classList.remove('cd-max-signaling');
      if (canvas) canvas.classList.remove('cd-field-responding');
      judgmentTimer = null;
    }, JUDGMENT_MS);
  }

  function intelligenceSignature(overview) {
    const domains = (overview && overview.domains) || [];
    return domains
      .map((d) => {
        const t = d.transition
          ? `${d.transition.previousState}:${d.transition.newState}:${d.transition.changedAt || ''}`
          : '';
        const intel = d.intelligence && d.intelligence.active ? '1' : '0';
        return `${d.id}:${d.priority}:${intel}:${t}`;
      })
      .join('|');
  }

  function maybeRespondToJudgment(overview) {
    const sig = intelligenceSignature(overview);
    if (lastMaxSignature && sig !== lastMaxSignature) {
      const elevated = (overview.domains || []).find(
        (d) =>
          (d.transition && isElevationTransition(d.transition)) ||
          (d.intelligence && d.intelligence.active)
      );
      if (elevated) respondToJudgment(elevated.id);
    }
    lastMaxSignature = sig;
  }

  function readCalibrationRequest() {
    try {
      const params = new URLSearchParams(window.location.search);
      const raw =
        params.get('calibrateTransition') ||
        (params.get('calibrate') === '1' ? 'acquisition:elevated' : '');
      if (!raw) return null;
      const [domainId, newState] = raw.split(':');
      return {
        domainId: domainId || 'acquisition',
        newState: newState || 'elevated',
        from: 'normal',
      };
    } catch (_) {
      return null;
    }
  }

  function scheduleCalibrationPreview() {
    if (!pendingCalibration || listView) return;
    const request = pendingCalibration;
    pendingCalibration = null;
    if (calibrationTimer) window.clearTimeout(calibrationTimer);
    const delay = reducedMotion() ? 0 : CALIBRATE_SETTLE_MS;
    calibrationTimer = window.setTimeout(() => {
      calibrationTimer = null;
      previewPriorityTransition(request.domainId, request.newState, {
        from: request.from,
      });
    }, delay);
  }

  /**
   * Development/testing hook — force a controlled priority-band change so the
   * full Max-originated spatial sequence can be validated (SPEC-097D).
   * Query: ?calibrate=1 or ?calibrateTransition=acquisition:elevated
   */
  function previewPriorityTransition(domainId, newState, options = {}) {
    if (!activeOverview || !els.deck) return false;
    const from = options.from || 'normal';
    const to = newState || 'elevated';
    if (PRIORITY_RANK[from] == null || PRIORITY_RANK[to] == null) return false;
    if (!findDomain(domainId)) return false;

    const apply = (priority, transition) => {
      const domains = (activeOverview.domains || []).map((d) => {
        if (d.id !== domainId) return d;
        return {
          ...d,
          priority,
          previousPriority: transition ? transition.previousState : null,
          intelligence: {
            ...(d.intelligence || {}),
            active: Boolean(transition && isElevationTransition(transition)),
          },
          transition,
        };
      });
      return render({
        ...activeOverview,
        domains,
        generatedAt: new Date().toISOString(),
      });
    };

    apply(from, null);
    const stepDelay = options.immediate || reducedMotion() ? 0 : 80;
    window.setTimeout(() => {
      apply(to, {
        previousState: from,
        newState: to,
        changedAt: new Date().toISOString(),
        reason: 'Calibration preview — Max revised this domain’s priority.',
        evidenceRefs: [],
      });
    }, stepDelay);

    return true;
  }

  function renderListFallback(items) {
    if (!els.list) return;
    els.list.innerHTML = items
      .map((item) => {
        const priority = PRIORITY_LABELS[item.priority] || item.priority;
        const changed = item.transition
          ? ` · Changed to ${PRIORITY_LABELS[item.transition.newState] || item.transition.newState}`
          : '';
        return `
          <button type="button" class="cd-spatial-list-item cd-priority-${esc(item.priority)}" data-domain-id="${esc(item.id)}" aria-label="${esc(item.label)}, ${esc(priority)}${changed}">
            <span class="cd-spatial-list-label">${esc(item.label)}</span>
            <span class="cd-spatial-list-priority">${esc(priority)}</span>
            <span class="cd-spatial-list-summary">${esc(item.summary)}</span>
            ${item.intelligence ? '<span class="cd-spatial-list-intel">New intelligence</span>' : ''}
          </button>`;
      })
      .join('');

    els.list.querySelectorAll('[data-domain-id]').forEach((btn) => {
      btn.addEventListener('click', () => openDomainDrawer(btn.dataset.domainId));
    });
  }

  function renderUnseenBanner(changes) {
    if (!els.unseenBanner) return;
    if (!changes.length) {
      els.unseenBanner.hidden = true;
      els.unseenBanner.innerHTML = '';
      return;
    }
    els.unseenBanner.hidden = false;
    els.unseenBanner.innerHTML = `
      <p class="cd-unseen-label">Since your last visit</p>
      <ul class="cd-unseen-list">
        ${changes
          .map(
            (c) =>
              `<li><strong>${esc(c.label)}</strong> ${c.direction === 'up' ? '↑' : '↓'} ${esc(c.summary)}</li>`
          )
          .join('')}
      </ul>`;
  }

  function findDomain(domainId) {
    if (!activeOverview) return null;
    return (activeOverview.domains || []).find((d) => d.id === domainId) || null;
  }

  function setDomainFocus(domainId) {
    nodeByDomain.forEach((node, id) => {
      node.classList.toggle('cd-spatial-node-focused', id === domainId);
    });
    if (activeOverview) renderConnections(activeOverview.domains || []);
  }

  function openDomainDrawer(domainId) {
    const domain = findDomain(domainId);
    if (!domain || !els.drawer) return;
    activeDomainId = domainId;
    setDomainFocus(domainId);
    updateAskPlaceholder(activeOverview && activeOverview.maxAnchor, domainId);

    if (els.drawerTitle) els.drawerTitle.textContent = domain.label;
    if (els.drawerEyebrow) {
      els.drawerEyebrow.textContent = PRIORITY_LABELS[domain.priority] || domain.priority;
    }
    if (els.drawerBody) els.drawerBody.innerHTML = renderDrawerBody(domain);
    if (els.drawerReview) {
      const recommendations = (domain.drawer && domain.drawer.recommendations) || [];
      els.drawerReview.hidden = domainId !== 'content' || recommendations.length === 0;
      els.drawerReview.onclick = () => {
        closeDomainDrawer();
        document.dispatchEvent(new CustomEvent('pulseforge:content-review'));
      };
    }
    if (els.drawerOpen) {
      const action = primaryWorkspaceAction(domainId);
      els.drawerOpen.hidden = !action;
      els.drawerOpen.textContent = action ? action.label : '';
      if (action) els.drawerOpen.href = action.href;
      else els.drawerOpen.removeAttribute('href');
    }

    els.drawer.hidden = false;
    document.body.classList.add('cd-domain-open');

    bindDrawerActions(domain);
  }

  function closeDomainDrawer() {
    if (!els.drawer) return;
    els.drawer.hidden = true;
    activeDomainId = null;
    document.body.classList.remove('cd-domain-open');
    setDomainFocus(null);
    updateAskPlaceholder(activeOverview && activeOverview.maxAnchor, null);
  }

  function bindDrawerActions(domain) {
    if (!els.drawerBody) return;

    els.drawerBody.querySelectorAll('[data-sketch-objective][data-sketch-site]').forEach(button => {
      button.addEventListener('click', () => {
        const objectiveId = button.dataset.sketchObjective;
        const siteId = button.dataset.sketchSite;
        closeDomainDrawer();
        handlers.onOpenSketchStudio?.({ objectiveId, siteId });
      });
    });

    els.drawerBody.querySelectorAll('[data-cd-explain]').forEach((btn) => {
      btn.addEventListener('click', () => openPriorityExplain(domain));
    });

    els.drawerBody.querySelectorAll('[data-cd-mission-id]').forEach((btn) => {
      btn.addEventListener('click', () => {
        if (handlers.onOpenMission) {
          handlers.onOpenMission(btn.dataset.cdMissionId);
        }
        closeDomainDrawer();
      });
    });

    els.drawerBody.querySelectorAll('[data-cd-rec-id]').forEach((btn) => {
      btn.addEventListener('click', () => {
        if (handlers.onReviewRecommendation) {
          handlers.onReviewRecommendation(btn.dataset.cdRecId);
        }
        closeDomainDrawer();
      });
    });

    if (els.drawerDiscuss) {
      els.drawerDiscuss.onclick = () => {
        if (handlers.onDiscussMax) {
          handlers.onDiscussMax({ domainId: domain.id, domain });
        }
        closeDomainDrawer();
      };
    }
  }

  function renderDrawerBody(domain) {
    const drawer = domain.drawer || {};
    const parts = [];

    if (drawer.snapshot) {
      parts.push(renderDomainSnapshot(drawer.snapshot));
    }

    if (domain.summary && domain.summary.lines.length) {
      parts.push(
        `<section class="cd-domain-group"><h3 class="cd-domain-group-title">What Max sees</h3><ul class="cd-domain-summary">${domain.summary.lines
          .map((l) => `<li>${esc(l)}</li>`)
          .join('')}</ul></section>`
      );
    }

    if (domain.transition) {
      parts.push(`
        <button type="button" class="cd-domain-explain-link" data-cd-explain>
          Elevated by Max — why this moved
        </button>`);
    }

    if (domain.id === 'campaigns' && drawer.groups) {
      parts.push(renderCampaignGroups(drawer.groups));
    } else if (domain.id === 'content' && drawer.recommendations) {
      parts.push(renderContentItems(drawer.recommendations));
    } else if (domain.id === 'acquisition') {
      parts.push(renderAcquisitionItems(drawer));
    } else if (domain.id === 'clients' && drawer.objectives) {
      parts.push(renderClientItems(drawer.objectives));
    }

    return parts.join('') || '<p class="cd-domain-empty">No additional detail right now.</p>';
  }

  function renderDomainSnapshot(snapshot) {
    const metrics = (snapshot.metrics || []).filter((item) => item && item.value != null);
    if (!metrics.length) return '';
    return `
      <section class="cd-domain-overview">
        <h3 class="cd-domain-group-title">${esc(snapshot.title || 'Current view')}</h3>
        <div class="cd-domain-metrics">
          ${metrics.map((item) => `
            <div class="cd-domain-metric">
              <strong>${esc(item.value)}</strong>
              <span>${esc(item.label)}</span>
            </div>`).join('')}
        </div>
      </section>`;
  }

  function primaryWorkspaceAction(domainId) {
    if (domainId === 'acquisition') {
      return { label: 'Review pipeline', href: '/dashboard#pf-tab=pipeline' };
    }
    if (domainId === 'clients') {
      return { label: 'View My Business', href: '/client-intel' };
    }
    if (domainId === 'campaigns') {
      return { label: 'View pipeline', href: '/dashboard#pf-tab=pipeline' };
    }
    return null;
  }

  function renderCampaignGroups(groups) {
    const sections = [
      ['needsAttention', 'Needs attention'],
      ['active', 'Active'],
      ['recent', 'Recent'],
      ['archived', 'Archived / Historical'],
    ];
    return sections
      .map(([key, title]) => {
        const items = groups[key] || [];
        if (!items.length) return '';
        return `
          <section class="cd-domain-group">
            <h3 class="cd-domain-group-title">${esc(title)}</h3>
            <ul class="cd-domain-items">
              ${items
                .map(
                  (m) => `
                <li>
                  <button type="button" class="cd-domain-item-btn" data-cd-mission-id="${esc(m.id)}">
                    <span class="cd-domain-item-title">${esc(m.title || 'Mission')}</span>
                    <span class="cd-domain-item-meta">${esc(m.statusLabel || m.status || '')}</span>
                  </button>
                </li>`
                )
                .join('')}
            </ul>
          </section>`;
      })
      .join('');
  }

  function renderContentItems(recs) {
    if (!recs.length) return '';
    return `
      <section class="cd-domain-group">
        <h3 class="cd-domain-group-title">Recommendations</h3>
        <ul class="cd-domain-items">
          ${recs
            .map(
              (r) => `
            <li>
              <button type="button" class="cd-domain-item-btn" data-cd-rec-id="${esc(r.id)}">
                <span class="cd-domain-item-title">${esc(r.title)}</span>
                <span class="cd-domain-item-meta">${esc(r.status)}${r.channel ? ` · ${esc(r.channel)}` : ''}</span>
              </button>
            </li>`
            )
            .join('')}
        </ul>
      </section>`;
  }

  function renderAcquisitionItems(drawer) {
    const parts = [];
    if (drawer.aoIntelligence) {
      parts.push('<p class="cd-domain-ao">AO Intelligence active</p>');
    }
    const priorities = drawer.priorityItems || [];
    if (priorities.length) {
      parts.push(`
        <section class="cd-domain-group">
          <h3 class="cd-domain-group-title">Priorities</h3>
          <ul class="cd-domain-items">${priorities
            .map((p) => `<li><span class="cd-domain-item-title">${esc(p.title)}</span></li>`)
            .join('')}</ul>
        </section>`);
    }
    const alerts = drawer.watchAlerts || [];
    if (alerts.length) {
      parts.push(`
        <section class="cd-domain-group">
          <h3 class="cd-domain-group-title">Market signals</h3>
          <ul class="cd-domain-items">${alerts
            .map((a) => `<li><span class="cd-domain-item-title">${esc(a.title)}</span></li>`)
            .join('')}</ul>
        </section>`);
    }
    return parts.join('');
  }

  function renderClientItems(objectives) {
    if (!objectives.length) return '';
    return `
      <section class="cd-domain-group">
        <h3 class="cd-domain-group-title">Client objectives</h3>
        <ul class="cd-domain-items">
          ${objectives
            .map(
              (o) => `
            <li>
              <span class="cd-domain-item-title">${esc(o.title)}</span>
              <span class="cd-domain-item-meta">${esc(o.status)}</span>
              ${o.sketchStatus === 'Unavailable' ? '<span>Sketch site information unavailable</span>' : ''}
              ${o.sketchStatus === 'Ambiguous' ? '<span>Multiple Sketch sites linked</span>' : ''}
              ${o.sketchStudio ? `<button type="button" class="cd-domain-item-action" data-sketch-objective="${esc(o.sketchStudio.objectiveId)}" data-sketch-site="${esc(o.sketchStudio.siteId)}">Open Sketch Studio</button>` : ''}
            </li>`
            )
            .join('')}
        </ul>
      </section>`;
  }

  function openPriorityExplain(domain) {
    if (!els.explain || !els.explainBody || !domain.transition) return;
    const t = domain.transition;
    els.explainBody.innerHTML = `
      <div class="cd-explain-block">
        <p class="cd-explain-kicker">Changed</p>
        <p>${esc(PRIORITY_LABELS[t.previousState] || t.previousState)} → ${esc(PRIORITY_LABELS[t.newState] || t.newState)}</p>
      </div>
      <div class="cd-explain-block">
        <p class="cd-explain-kicker">Why Max elevated it</p>
        <p>${esc(t.reason)}</p>
      </div>
      ${
        t.evidenceRefs && t.evidenceRefs.length
          ? `<div class="cd-explain-block"><p class="cd-explain-kicker">Evidence</p><ul>${t.evidenceRefs
              .map((e) => `<li>${esc(e.label || e.kind)}</li>`)
              .join('')}</ul></div>`
          : ''
      }
      <p class="cd-explain-time">Changed ${esc(formatTime(t.changedAt))}</p>`;
    els.explain.hidden = false;
  }

  function closePriorityExplain() {
    if (els.explain) els.explain.hidden = true;
  }

  function formatTime(iso) {
    if (!iso) return '';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return new Intl.DateTimeFormat(undefined, {
      hour: 'numeric',
      minute: '2-digit',
    }).format(d);
  }

  function syncViewVisibility() {
    if (!els.deck) return;
    if (els.list) els.list.hidden = !listView;
    if (els.canvas) els.canvas.hidden = listView;
  }

  function setListView(enabled, options = {}) {
    listView = Boolean(enabled);
    if (els.deck) els.deck.classList.toggle('cd-spatial-list-mode', listView);
    syncViewVisibility();
    if (els.viewToggle) {
      els.viewToggle.textContent = listView ? 'View spatially' : 'View as list';
      els.viewToggle.setAttribute('aria-pressed', listView ? 'true' : 'false');
    }
    if (!options.silent) {
      try {
        if (canonicalScope) localStorage.setItem(`${canonicalScope}:domainView`, listView ? 'list' : 'spatial');
      } catch (_) {
        /* ignore */
      }
    }
    if (!listView && activeOverview) {
      renderConnections(activeOverview.domains || []);
    }
  }

  function restoreViewPreference() {
    try {
      const pref = canonicalScope ? localStorage.getItem(`${canonicalScope}:domainView`) : null;
      setListView(pref === 'list', { silent: true });
    } catch (_) {
      /* ignore */
    }
  }

  function canonicalObjects() {
    if (!canonicalProjection) return [];
    const tenant = String(canonicalProjection.tenantId);
    return (Array.isArray(canonicalProjection.objects) ? canonicalProjection.objects : [])
      .filter(item => item && typeof item.id === 'string' && String(item.tenantId) === tenant);
  }

  function canonicalById(id) {
    return canonicalObjects().find(item => item.id === id) || null;
  }

  function defaultCanonicalState() {
    return { mode: 'explore', selectedId: null, following: true, pinnedId: null,
      layoutLocked: false, positions: {} };
  }

  function readCanonicalPreference(scope) {
    if (!scope) return defaultCanonicalState();
    try {
      const value = JSON.parse(localStorage.getItem(scope) || 'null');
      if (!value || typeof value !== 'object') return defaultCanonicalState();
      return {
        mode: ['explore', 'focus', 'spatial'].includes(value.mode) ? value.mode : 'explore',
        selectedId: typeof value.selectedId === 'string' ? value.selectedId : null,
        following: value.following !== false,
        pinnedId: typeof value.pinnedId === 'string' ? value.pinnedId : null,
        layoutLocked: value.layoutLocked === true,
        positions: value.positions && typeof value.positions === 'object' && !Array.isArray(value.positions)
          ? value.positions : {},
      };
    } catch (_) { return defaultCanonicalState(); }
  }

  function saveCanonicalPreference() {
    if (!canonicalScope || !canonicalState) return;
    const ids = new Set(canonicalObjects().map(item => item.id));
    const positions = Object.fromEntries(Object.entries(canonicalState.positions)
      .filter(([id, point]) => ids.has(id) && point && Number.isFinite(point.x)
        && Number.isFinite(point.y) && point.x >= 0 && point.x <= 100 && point.y >= 0 && point.y <= 100));
    try {
      localStorage.setItem(canonicalScope, JSON.stringify({
        mode: canonicalState.mode, selectedId: canonicalState.selectedId,
        following: canonicalState.following, pinnedId: canonicalState.pinnedId,
        layoutLocked: canonicalState.layoutLocked, positions,
      }));
    } catch (_) { /* presentation preferences are optional */ }
  }

  function el(tag, className, value) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (value != null) node.textContent = String(value);
    return node;
  }

  function objectLabel(item) {
    return ({ strategic_objective: 'Strategic objective', executable_mission: 'AMO mission',
      prospect: 'Prospect', company: 'Company' })[item.type] || String(item.type || 'Record').replaceAll('_', ' ');
  }

  function objectTitle(item) {
    return item.title || `Untitled ${objectLabel(item).toLowerCase()}`;
  }

  function selectCanonical(id) {
    if (!canonicalById(id)) return;
    const focusedInside = els.canonical?.contains(document.activeElement);
    canonicalState.selectedId = id;
    saveCanonicalPreference();
    paintCanonical();
    if (focusedInside) {
      const card = [...els.canonical.querySelectorAll('[data-object-id]')]
        .find(node => node.dataset.objectId === id && node.getClientRects().length);
      const target = card || els.canonical.querySelector('.lw-detail h3');
      if (target && !card) target.tabIndex = -1;
      target?.focus({ preventScroll: true });
    }
  }

  function setCanonicalMode(mode) {
    if (!canonicalState || !['explore', 'focus', 'spatial'].includes(mode)) return;
    canonicalState.mode = mode;
    saveCanonicalPreference();
    paintCanonical();
  }

  function companyFor(prospect, ref) {
    if (prospect.type !== 'prospect' || ref?.type !== 'company'
      || canonicalProjection.sources?.prospects?.status !== 'available'
      || !Array.isArray(canonicalProjection.relatedCompanies)) return null;
    const matches = canonicalProjection.relatedCompanies.filter(target => target?.id === ref.id);
    if (matches.length !== 1) return null;
    const [target] = matches;
    const source = target.source;
    if (target.type !== 'company' || target.tenantId !== canonicalTenant
      || typeof target.name !== 'string' || !target.name.trim()
      || source?.system !== 'prospect_workspace' || source.provenance !== 'stored_record'
      || typeof source.recordId !== 'string' || !source.recordId.trim()
      || target.id !== `${canonicalTenant}:company:${source.recordId}`) return null;
    return target;
  }

  function renderCompanyDetail(prospect, company) {
    const detail = el('section', 'lw-detail lw-company-detail');
    const heading = el('h3', '', company.name);
    heading.tabIndex = -1;
    const back = el('button', 'lw-related-link lw-company-back', 'Back to prospect');
    back.type = 'button';
    back.addEventListener('click', () => {
      if (!back.isConnected) return;
      companyDetail = null;
      paintCanonical();
      [...els.canonical.querySelectorAll('.lw-company-link')]
        .find(link => link.dataset.companyId === company.id)?.focus();
    });
    detail.append(el('p', 'lw-kicker', 'Company'), heading,
      el('p', 'lw-source', `Linked from prospect ${objectTitle(prospect)} · CRM company record`), back);
    return detail;
  }

  function detailFor(item) {
    if (companyDetail?.prospectId === item.id) {
      const company = companyFor(item, companyDetail.ref);
      if (company) return renderCompanyDetail(item, company);
    }
    const detail = el('section', 'lw-detail');
    detail.append(el('p', 'lw-kicker', objectLabel(item)), el('h3', '', objectTitle(item)));
    const state = item.lifecycle?.status || item.state || 'Unavailable';
    detail.append(el('p', 'lw-state', `${state}${item.lifecycle?.stage ? ` · ${item.lifecycle.stage}` : ''}`));
    detail.append(el('p', 'lw-source', `Source: ${item.source?.system || 'unavailable'} · ${item.source?.provenance || 'unavailable'}`));
    detail.append(el('p', 'lw-verification', item.verification === 'verified' ? 'Verified' : 'Verification unavailable'));
    for (const value of item.uncertainty || []) detail.append(el('p', 'lw-uncertain', `Uncertain: ${value.replaceAll('_', ' ')}`));
    for (const value of item.missing || []) detail.append(el('p', 'lw-missing', `Missing: ${value.replaceAll('_', ' ')}`));
    const related = Array.isArray(item.related) ? item.related : [];
    if (related.length) {
      const group = el('div', 'lw-related');
      group.append(el('h4', '', 'Related records'));
      for (const ref of related) {
        const company = companyFor(item, ref);
        if (company) {
          const button = el('button', 'lw-related-link lw-company-link', `View company: ${company.name}`);
          button.type = 'button';
          button.dataset.companyId = company.id;
          const model = canonicalProjection;
          button.addEventListener('click', () => {
            if (!button.isConnected || canonicalProjection !== model) return;
            companyDetail = { prospectId: item.id, ref };
            paintCanonical();
            els.canonical.querySelector('.lw-company-detail h3')?.focus();
          });
          group.append(button);
          continue;
        }
        const target = canonicalById(ref?.id);
        if (target && String(target.tenantId) === canonicalTenant) {
          const button = el('button', 'lw-related-link', objectTitle(target));
          button.type = 'button';
          button.addEventListener('click', () => selectCanonical(target.id));
          group.append(button);
        } else {
          group.append(el('p', 'lw-missing', 'Related record unavailable in this workspace view'));
        }
      }
      detail.append(group);
    }
    return detail;
  }

  function cardFor(item, spatial = false, index = 0, columns = 3, planeHeight = 520) {
    const card = el('button', spatial ? 'lw-object lw-object-spatial' : 'lw-object');
    card.type = 'button';
    card.dataset.objectId = item.id;
    card.setAttribute('aria-pressed', String(canonicalState.selectedId === item.id));
    card.append(el('span', 'lw-object-type', objectLabel(item)), el('strong', '', objectTitle(item)),
      el('small', '', item.state || 'State unavailable'));
    if (item.verification === 'verified') card.append(el('span', 'lw-object-verified', 'Verified'));
    if (item.uncertainty?.length || item.missing?.length) card.append(el('span', 'lw-object-uncertain', 'Details incomplete'));
    card.addEventListener('click', () => {
      if (suppressCanonicalClick) { suppressCanonicalClick = false; return; }
      selectCanonical(item.id);
    });
    if (spatial) {
      const point = canonicalState.positions[item.id] || {
        x: 5 + (index % columns) * (columns === 2 ? 46 : 30),
        y: (38 + Math.floor(index / columns) * 162) / planeHeight * 100,
      };
      card.style.left = `${Math.max(2, Math.min(82, Number(point.x) || 2))}%`;
      card.style.top = `${Math.max(5, Math.min(90, Number(point.y) || 5))}%`;
      card.addEventListener('pointerdown', event => beginCanonicalDrag(event, card, item.id));
    }
    return card;
  }

  function beginCanonicalDrag(event, card, id) {
    if (canonicalState.layoutLocked || event.button !== 0) return;
    const plane = card.parentElement;
    const rect = plane.getBoundingClientRect();
    const origin = { x: event.clientX, y: event.clientY,
      left: parseFloat(card.style.left), top: parseFloat(card.style.top) };
    let moved = false;
    card.setPointerCapture(event.pointerId);
    const move = next => {
      if (Math.abs(next.clientX - origin.x) + Math.abs(next.clientY - origin.y) > 4) moved = true;
      if (!moved) return;
      card.style.left = `${Math.max(2, Math.min(82, origin.left + (next.clientX - origin.x) / rect.width * 100))}%`;
      card.style.top = `${Math.max(5, Math.min(90, origin.top + (next.clientY - origin.y) / rect.height * 100))}%`;
    };
    const end = () => {
      card.removeEventListener('pointermove', move);
      card.removeEventListener('pointerup', end);
      card.removeEventListener('pointercancel', end);
      if (!moved) return;
      suppressCanonicalClick = true;
      window.setTimeout(() => { suppressCanonicalClick = false; }, 0);
      canonicalState.positions[id] = { x: parseFloat(card.style.left), y: parseFloat(card.style.top) };
      saveCanonicalPreference();
    };
    card.addEventListener('pointermove', move);
    card.addEventListener('pointerup', end);
    card.addEventListener('pointercancel', end);
  }

  function paintCanonical() {
    if (!canonicalProjection || !els.canonical || !canonicalState) return;
    const objects = canonicalObjects();
    const selected = canonicalById(canonicalState.selectedId);
    const inspected = canonicalState.following ? selected : canonicalById(canonicalState.pinnedId);
    const detailObject = canonicalState.mode === 'focus' ? selected : inspected;
    if (companyDetail && companyDetail.prospectId !== detailObject?.id) companyDetail = null;
    document.body.classList.add('lw-active');
    els.deck.hidden = false;
    els.canonical.hidden = false;
    els.canonical.dataset.mode = canonicalState.mode;
    document.body.dataset.lwMode = canonicalState.mode;
    if (els.modes) {
      els.modes.hidden = false;
      els.modes.querySelectorAll('[data-lw-mode]').forEach(button => {
        button.setAttribute('aria-pressed', String(button.dataset.lwMode === canonicalState.mode));
      });
    }
    if (els.pin) {
      els.pin.hidden = !selected;
      els.pin.textContent = canonicalState.following ? 'Pin details' : 'Follow selection';
      els.pin.setAttribute('aria-pressed', String(!canonicalState.following));
    }
    if (els.lock) {
      els.lock.hidden = canonicalState.mode !== 'spatial';
      els.lock.textContent = canonicalState.layoutLocked ? 'Unlock layout' : 'Lock layout';
      els.lock.setAttribute('aria-pressed', String(canonicalState.layoutLocked));
    }
    if (window.LivingWorkspaceField) {
      if (els.lock) els.lock.hidden = false;
      // The field owns its own accessible list view; keep the legacy domain
      // toggle out of this composition rather than hiding the whole canvas.
      if (els.viewToggle) els.viewToggle.hidden = true;
      window.LivingWorkspaceField.render({ root: els.canonical,
        projection: canonicalProjection, overview: activeOverview,
        scope: canonicalScope, state: canonicalState, objects,
        detailFor, select: selectCanonical, setMode: setCanonicalMode,
        savePreference: saveCanonicalPreference, repaint: paintCanonical });
      return;
    }
    els.canonical.replaceChildren();
    const unavailable = Object.entries(canonicalProjection.sources || {})
      .filter(([, source]) => source?.status !== 'available')
      .map(([name, source]) => `${name}: ${source?.status || 'unavailable'}`);
    if (unavailable.length) els.canonical.append(el('p', 'lw-source-status', unavailable.join(' · ')));
    if (!objects.length) {
      els.canonical.append(el('p', 'lw-empty', 'No canonical objects available for this workspace view.'));
      return;
    }
    if (canonicalState.mode === 'focus') {
      els.canonical.append(selected ? detailFor(selected) : el('p', 'lw-empty', 'Select a record in Explore or Spatial to focus it.'));
      return;
    }
    const field = el('div', canonicalState.mode === 'spatial' ? 'lw-spatial-plane' : 'lw-explore-grid');
    const columns = window.innerWidth <= 1100 ? 2 : 3;
    const planeHeight = Math.max(520, Math.ceil(objects.length / columns) * 162 + 45);
    if (canonicalState.mode === 'spatial') field.style.minHeight = `${planeHeight}px`;
    for (const [index, item] of objects.entries()) field.append(cardFor(item,
      canonicalState.mode === 'spatial', index, columns, planeHeight));
    els.canonical.append(field);
    if (inspected) els.canonical.append(detailFor(inspected));
  }

  function renderCanonical(projection, { operatorId = null, activeTenant = null } = {}) {
    if (!els.deck) bindElements();
    companyDetail = null;
    canonicalNavigationIdentity = null;
    if (!projection || !/^[1-9]\d*$/.test(String(projection.tenantId))
      || (activeTenant != null && String(projection.tenantId) !== String(activeTenant))) {
      resetCanonical(); return false;
    }
    const tenant = String(projection.tenantId);
    const scope = operatorId != null && String(operatorId).trim()
      ? `pulseforge.commandDeck.presentation.v1:${encodeURIComponent(String(operatorId))}:${tenant}:one-canvas`
      : null;
    if (tenant !== canonicalTenant || scope !== canonicalScope || !canonicalState) {
      canonicalTenant = tenant;
      canonicalScope = scope;
      canonicalState = readCanonicalPreference(scope);
      restoreViewPreference();
    }
    canonicalProjection = projection;
    if (!canonicalById(canonicalState.selectedId)) canonicalState.selectedId = null;
    if (!canonicalById(canonicalState.pinnedId)) {
      canonicalState.pinnedId = null; canonicalState.following = true;
    }
    paintCanonical();
    renderRecentConversations();
    return true;
  }

  function resetCanonical() {
    window.LivingWorkspaceField?.reset();
    canonicalProjection = null; canonicalTenant = null; canonicalScope = null;
    companyDetail = null;
    canonicalState = null; canonicalNavigationIdentity = null; suppressCanonicalClick = false;
    document.body.classList.remove('lw-active');
    delete document.body.dataset.lwMode;
    if (els.canonical) { els.canonical.hidden = true; els.canonical.replaceChildren(); }
    if (els.modes) els.modes.hidden = true;
    if (els.pin) els.pin.hidden = true;
    if (els.lock) els.lock.hidden = true;
    if (els.viewToggle) els.viewToggle.hidden = false;
  }

  function bindCanonicalNavigationIdentity(identity) {
    if (!canonicalProjection || !canonicalScope || !identity
      || String(identity.tenantId) !== canonicalTenant
      || !String(identity.actorId || '').trim()
      || !canonicalScope.includes(`:${encodeURIComponent(String(identity.actorId))}:${canonicalTenant}:`)
      || !Number.isSafeInteger(identity.requestGeneration)
      || identity.requestGeneration < 0
      || !Number.isSafeInteger(identity.sessionGeneration)
      || identity.sessionGeneration < 0
      || (identity.conversationId != null && (typeof identity.conversationId !== 'string'
        || !identity.conversationId || identity.conversationId.length > 160))) return false;
    if (identity.conversationId && canonicalNavigationIdentity?.conversationId === identity.conversationId
      && (identity.sessionGeneration < canonicalNavigationIdentity.sessionGeneration
        || (identity.sessionGeneration === canonicalNavigationIdentity.sessionGeneration
          && identity.requestGeneration <= canonicalNavigationIdentity.requestGeneration))) return false;
    canonicalNavigationIdentity = { tenantId: canonicalTenant,
      actorId: String(identity.actorId), requestGeneration: identity.requestGeneration,
      sessionGeneration: identity.sessionGeneration,
      ...(identity.conversationId ? { conversationId: String(identity.conversationId),
        snapshot: JSON.stringify(window.SpatialDeck.getCanonicalSelectionContext()) } : {}) };
    return true;
  }

  function canonicalNavigationCurrent(action) {
    const bound = canonicalNavigationIdentity;
    return bound && action && action.type === 'reveal_canonical_object'
      && String(action.tenantId) === bound.tenantId && String(action.actorId) === bound.actorId
      && action.requestGeneration === bound.requestGeneration && action.sessionGeneration === bound.sessionGeneration
      && action.conversationId === bound.conversationId
      && (!bound.conversationId || bound.snapshot === JSON.stringify(window.SpatialDeck.getCanonicalSelectionContext()));
  }

  // Use layout coordinates throughout. An overflowing descendant can have
  // positive text rects even when its complete scrollport has collapsed.
  function exposedBounds(node) {
    if (!node?.isConnected) return null;
    const box = node.getBoundingClientRect();
    let left = Math.max(0, box.left), right = Math.min(innerWidth, box.right);
    let top = Math.max(0, box.top), bottom = Math.min(innerHeight, box.bottom);
    for (let p = node; p; p = p.parentElement) {
      const css = getComputedStyle(p);
      if (p.hidden || p.inert || css.display === 'none' || css.visibility !== 'visible'
        || css.contentVisibility === 'hidden' || Number(css.opacity) === 0) return null;
      if (css.overflowX === 'visible' && css.overflowY === 'visible') continue;
      const r = p.getBoundingClientRect();
      if (css.overflowX !== 'visible') {
        left = Math.max(left, r.left + p.clientLeft);
        right = Math.min(right, r.left + p.clientLeft + p.clientWidth);
      }
      if (css.overflowY !== 'visible') {
        top = Math.max(top, r.top + p.clientTop);
        bottom = Math.min(bottom, r.top + p.clientTop + p.clientHeight);
      }
    }
    return right > left && bottom > top ? { left, top, right, bottom } : null;
  }

  function readableText(node, expected, owner = node) {
    const clip = exposedBounds(node);
    if (!clip || !node.textContent.trim() || (expected && node.textContent !== expected)) return false;
    const css = getComputedStyle(node);
    if (parseFloat(css.fontSize) === 0 || /, 0\)$/.test(css.webkitTextFillColor || css.color)) return false;
    // Sample actual glyph lines, not the empty center of a full-width block.
    const range = document.createRange();
    range.selectNodeContents(node);
    const lines = [...range.getClientRects()].filter(r => r.width && r.height);
    return lines.length > 0 && lines.every(r =>
      r.top + r.height * .2 >= clip.top && r.bottom - r.height * .2 <= clip.bottom
      && [.08, .3, .5, .7, .92].every(f => {
        const x = r.left + r.width * f;
        return x >= clip.left && x < clip.right && owner.contains(document.elementFromPoint(x, r.top + r.height / 2));
      }));
  }

  function usableSurface(node) {
    const box = exposedBounds(node);
    if (!box || box.right - box.left < 48 || box.bottom - box.top < 32) return false;
    const points = [.25, .5, .75];
    return points.filter(x => points.some(y => node.contains(document.elementFromPoint(
      box.left + x * (box.right - box.left), box.top + y * (box.bottom - box.top))))).length >= 2;
  }

  // Return an ephemeral witness for the *same* presentation at acknowledgement.
  // No DOM references or geometry are exported in the conversation receipt.
  function canonicalNavigationVisible(action) {
    const root = els.canonical, mode = canonicalState?.mode;
    const field = root.classList.contains('lw-field-root');
    if (!mode || root.dataset.mode !== mode || (field && root.dataset.workspaceView !== mode)
      || (action.mode && mode !== action.mode)
      || canonicalState.selectedId !== (action.anchorId || action.targetId)
      || !usableSurface(field ? root.querySelector('.work-area') : root)) return null;
    const witness = (surface, heading, content) => {
      const { x, y, width, height } = surface.getBoundingClientRect();
      return { surface, heading, content, layout: [x, y, width, height].join(',') };
    };
    if (action.presentationOnly) {
      const candidates = field ? root.querySelectorAll(mode === 'spatial' ? '#lwBusinessCanvas, #lwBusinessList' :
        mode === 'focus' ? '.panel-body' : '#lwBusinessCanvas, #lwBusinessList, .panel-body') : [root];
      const surface = [...candidates].find(usableSurface);
      return surface ? witness(surface) : null;
    }
    const item = canonicalById(canonicalState.selectedId);
    if (!item) return null;
    const ref = action.anchorId && item.related?.find(r => r.id === action.targetId);
    const company = ref && companyFor(item, ref);
    if (action.anchorId && (!company || companyDetail?.prospectId !== item.id
      || companyDetail.ref.id !== company.id)) return null;
    if (action.panelId && !window.LivingWorkspaceField?.describe()?.panels.some(p =>
      p.id === action.panelId && p.pinned && p.visible && p.recordId === item.id)) return null;
    for (const section of root.querySelectorAll('.lw-detail, .lw-investigation')) {
      const panel = section.closest('[data-panel-id]');
      const investigation = section.classList.contains('lw-investigation');
      if (field && panel?.dataset.recordId !== item.id) continue;
      if (action.panelId && panel?.dataset.panelId !== action.panelId) continue;
      if (Boolean(company) !== section.classList.contains('lw-company-detail')) continue;
      if (!field && mode !== 'focus' && !canonicalState.following && canonicalState.pinnedId !== item.id) continue;
      const heading = section.querySelector(investigation ? 'h2' : 'h3');
      const content = section.querySelector(investigation ? 'h2 + p' : company ? '.lw-source' : '.lw-state');
      const surface = panel?.querySelector('.panel-body') || section;
      const title = company ? company.name : investigation ? item.title || 'Untitled record' : objectTitle(item);
      if (usableSurface(surface) && readableText(heading, title) && readableText(content)
        && (!company || content.textContent === `Linked from prospect ${objectTitle(item)} · CRM company record`)) {
        return witness(surface, heading, content);
      }
    }
    if (action.panelId || action.anchorId || mode === 'focus') return null;
    for (const card of root.querySelectorAll('[data-object-id][aria-pressed=true]')) {
      const heading = card.querySelector('strong') || card;
      if (card.dataset.objectId === item.id && usableSurface(card)
        && readableText(heading, objectTitle(item), card)) return witness(card, heading);
    }
    return null;
  }

  function consumeCanonicalNavigation(action) {
    const bound = canonicalNavigationIdentity;
    const anchor = action?.anchorId && canonicalById(action.anchorId);
    const related = anchor?.related?.find(ref => ref.id === action.targetId);
    if (!canonicalNavigationCurrent(action) || bound.acknowledged
      || !canonicalState || !(action.anchorId ? anchor && companyFor(anchor, related) : canonicalById(action.targetId))
      || (action.mode != null && !['explore', 'focus', 'spatial'].includes(action.mode))) return null;
    const field = window.LivingWorkspaceField;
    if (action.panelId && (action.presentationOnly || action.anchorId || !field?.describe()?.panels.some(
      p => p.id === action.panelId && p.pinned && p.recordId === action.targetId))) return null;
    if ((anchor && anchor.id !== canonicalState.selectedId)
      || (action.presentationOnly && action.targetId !== canonicalState.selectedId)) return null;
    if (!action.presentationOnly) companyDetail = null;
    if (action.mode) setCanonicalMode(action.mode);
    selectCanonical(action.anchorId || action.targetId);
    if (anchor) { companyDetail = { prospectId: anchor.id, ref: related }; paintCanonical(); }
    if (field && !action.presentationOnly) {
      const recordId = action.anchorId || action.targetId;
      const panelId = action.panelId || (anchor ? 'details' :
        field.describe()?.panels.find(p => p.recordId === recordId && p.visible)?.id);
      if (panelId) field.foreground(panelId, recordId);
    }
    if (bound.conversationId) bound.snapshot = JSON.stringify(window.SpatialDeck.getCanonicalSelectionContext());
    bound.witness = canonicalNavigationVisible(action);
    const receipt = bound.witness ? { status: 'surface_rendered', type: action.type,
      tenantId: bound.tenantId, actorId: bound.actorId, targetId: action.targetId, mode: canonicalState.mode,
      presentationOnly: Boolean(action.presentationOnly),
      ...(action.panelId ? { panelId: action.panelId } : {}),
      ...(action.anchorId ? { anchorId: action.anchorId } : {}),
      ...(bound.conversationId ? { conversationId: bound.conversationId } : {}),
      requestGeneration: bound.requestGeneration, sessionGeneration: bound.sessionGeneration } : null;
    bound.receipt = receipt && Object.freeze(receipt);
    return receipt;
  }

  function matchCanonicalNavigationReceipt(action, receipt) {
    const bound = canonicalNavigationIdentity;
    if (!canonicalNavigationCurrent(action) || !receipt || bound.receipt !== receipt || bound.acknowledged
      || receipt.status !== 'surface_rendered' || receipt.type !== action.type
      || receipt.targetId !== action.targetId || receipt.mode !== action.mode
      || receipt.presentationOnly !== Boolean(action.presentationOnly)
      || String(receipt.tenantId) !== bound.tenantId || receipt.actorId !== bound.actorId
      || receipt.requestGeneration !== bound.requestGeneration || receipt.sessionGeneration !== bound.sessionGeneration
      || receipt.conversationId !== bound.conversationId || receipt.anchorId !== action.anchorId
      || receipt.panelId !== action.panelId) return false;
    const current = canonicalNavigationVisible(action);
    bound.receipt = null;
    if (!current || !Object.keys(current).every(k => current[k] === bound.witness[k])) return false;
    bound.acknowledged = true;
    return true;
  }

  function renderRecentConversations() {
    if (!els.recentSelect) return;
    let entries = [];
    try {
      entries = canonicalScope ? JSON.parse(localStorage.getItem(`${canonicalScope}:recentConversations`) || '[]') : [];
    } catch (_) {
      entries = [];
    }
    if (!entries.length) {
      els.recentSelect.hidden = true;
      return;
    }
    els.recentSelect.hidden = false;
    els.recentSelect.innerHTML = `<option value="">Recent ▾</option>${entries
      .slice(0, 8)
      .map(
        (e) =>
          `<option value="${esc(e.id || e.title)}">${esc(e.title || 'Conversation')} · ${esc(e.when || '')}</option>`
      )
      .join('')}`;
  }

  function recordConversation(title) {
    if (!title || !canonicalScope) return;
    let entries = [];
    try {
      entries = JSON.parse(localStorage.getItem(`${canonicalScope}:recentConversations`) || '[]');
    } catch (_) {
      entries = [];
    }
    entries.unshift({
      id: String(Date.now()),
      title: String(title).slice(0, 80),
      when: 'Today',
    });
    entries = entries.slice(0, 12);
    try {
      localStorage.setItem(`${canonicalScope}:recentConversations`, JSON.stringify(entries));
    } catch (_) {
      /* ignore */
    }
    renderRecentConversations();
  }

  function setupIntelFieldPause() {
    const pause = () => document.body.classList.add('cd-intel-paused');
    const resume = () => document.body.classList.remove('cd-intel-paused');

    document.addEventListener('visibilitychange', () => {
      if (document.hidden) pause();
      else resume();
    });

    if (reducedMotion()) pause();
  }

  function setupResizeHandler() {
    let resizeTimer = null;
    window.addEventListener('resize', () => {
      if (resizeTimer) window.clearTimeout(resizeTimer);
      resizeTimer = window.setTimeout(() => {
        if (activeOverview && !listView) {
          renderDomains(activeOverview.domains || []);
          renderConnections(activeOverview.domains || []);
        }
        if (canonicalProjection && canonicalState?.mode === 'spatial') paintCanonical();
      }, 120);
    });
  }

  function hide() {
    if (els.deck) els.deck.hidden = true;
  }

  function clear() {
    hide();
    if (judgmentTimer) {
      window.clearTimeout(judgmentTimer);
      judgmentTimer = null;
    }
    if (calibrationTimer) {
      window.clearTimeout(calibrationTimer);
      calibrationTimer = null;
    }
    pendingCalibration = null;
    activeOverview = null;
    activeDomainId = null;
    lastMaxSignature = null;
    signaledTransitions = new Set();
    nodeByDomain = new Map();
    if (els.orbit) {
      els.orbit.querySelectorAll('.cd-spatial-node').forEach((n) => n.remove());
    }
    if (els.connections) els.connections.innerHTML = '';
    if (els.list) els.list.innerHTML = '';
    if (els.unseenBanner) {
      els.unseenBanner.hidden = true;
      els.unseenBanner.innerHTML = '';
    }
    document.body.classList.remove('cd-domain-open', 'cd-intel-paused');
  }

  function init(options = {}) {
    bindElements();
    handlers.onDiscussMax = options.onDiscussMax || null;
    handlers.onOpenMission = options.onOpenMission || null;
    handlers.onOpenSketchStudio = options.onOpenSketchStudio || null;
    handlers.onReviewRecommendation = options.onReviewRecommendation || null;
    handlers.onAskMax = options.onAskMax || null;
    handlers.escapeHtml = options.escapeHtml || null;
    handlers.prefersReducedMotion = options.prefersReducedMotion || null;

    restoreViewPreference();
    setupIntelFieldPause();
    setupResizeHandler();
    pendingCalibration = readCalibrationRequest();

    if (els.viewToggle) {
      els.viewToggle.addEventListener('click', () => setListView(!listView));
    }
    if (els.modes) {
      els.modes.addEventListener('click', event => {
        const button = event.target.closest('[data-lw-mode]');
        if (button) setCanonicalMode(button.dataset.lwMode);
      });
    }
    if (els.pin) els.pin.addEventListener('click', () => {
      if (!canonicalState || !canonicalById(canonicalState.selectedId)) return;
      canonicalState.following = !canonicalState.following;
      canonicalState.pinnedId = canonicalState.following ? null : canonicalState.selectedId;
      saveCanonicalPreference(); paintCanonical();
    });
    if (els.lock) els.lock.addEventListener('click', () => {
      if (!canonicalState) return;
      canonicalState.layoutLocked = !canonicalState.layoutLocked;
      saveCanonicalPreference(); paintCanonical();
    });
    const max = document.getElementById('cdSpatialMax');
    const openMax = () => handlers.onAskMax?.({ page: 'command-deck', context: 'living_workspace' });
    if (max) {
      max.addEventListener('click', openMax);
      max.addEventListener('keydown', event => {
        if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); openMax(); }
      });
    }

    document.querySelectorAll('[data-cd-domain-close]').forEach((node) => {
      node.addEventListener('click', closeDomainDrawer);
    });
    document.querySelectorAll('[data-cd-explain-close]').forEach((node) => {
      node.addEventListener('click', closePriorityExplain);
    });

    if (els.recentSelect) {
      els.recentSelect.addEventListener('change', () => {
        const val = els.recentSelect.value;
        if (val && handlers.onAskMax) handlers.onAskMax({ prompt: null, conversationId: val });
        els.recentSelect.value = '';
      });
    }

    document.addEventListener('keydown', (event) => {
      if (event.key !== 'Escape') return;
      if (els.explain && !els.explain.hidden) {
        closePriorityExplain();
        return;
      }
      if (els.drawer && !els.drawer.hidden) closeDomainDrawer();
    });
  }

  window.SpatialDeck = {
    init,
    render,
    renderCanonical,
    resetCanonical,
    bindCanonicalNavigationIdentity,
    consumeCanonicalNavigation,
    matchCanonicalNavigationReceipt,
    isCanonicalNavigationCurrent: action => canonicalNavigationCurrent(action) && !canonicalNavigationIdentity.acknowledged,
    invalidateCanonicalNavigation: () => { canonicalNavigationIdentity = null; },
    getCanonicalSelectionContext: () => {
      if (!canonicalProjection || !canonicalState || !canonicalTenant) return null;
      const field = window.LivingWorkspaceField?.describe();
      if (!field) return null;
      if (companyDetail) {
        const panel = field.panels.find(item => item.id === 'details' && item.recordId === companyDetail.prospectId);
        const prospect = canonicalById(companyDetail.prospectId);
        if (panel && prospect && companyFor(prospect, companyDetail.ref)) panel.relatedCompanyId = companyDetail.ref.id;
      }
      return { version: 'living_workspace_selection.v1', tenantId: canonicalTenant,
        selectedId: canonicalById(canonicalState.selectedId)?.id || null,
        mode: canonicalState.mode, layoutLocked: Boolean(canonicalState.layoutLocked), ...field };
    },
    hide,
    clear,
    openDomainDrawer,
    closeDomainDrawer,
    recordConversation,
    setListView,
    findDomain,
    previewPriorityTransition,
    getActiveDomainId: () => activeDomainId,
  };
})();
