'use strict';

// Presentation adapter only. Canonical identity and business truth stay server-owned.
(function (root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else root.LivingWorkspaceModel = api;
}(typeof window === 'undefined' ? null : window, function () {
  const DOMAINS = ['acquisition', 'content', 'clients', 'campaigns'];
  const TYPES = { prospect: ['acquisition', 'Prospect'], strategic_objective: ['clients', 'Strategic objective'], executable_mission: ['campaigns', 'AMO mission'] };
  const finite = (n, fallback, low, high) => typeof n === 'number' && Number.isFinite(n) ? Math.max(low, Math.min(high, n)) : fallback;
  const text = (value, fallback = '') => typeof value === 'string' ? value : fallback;

  function build(projection, overview, name) {
    const tenant = text(projection?.tenantId);
    if (!/^[1-9]\d*$/.test(tenant)) throw new Error('workspace_tenant_required');
    const seen = new Set();
    const canonical = (Array.isArray(projection.objects) ? projection.objects : []).filter(item => {
      if (!item || item.tenantId !== tenant || !TYPES[item.type] || typeof item.id !== 'string'
        || !item.id.startsWith(`${tenant}:${item.type}:`) || seen.has(item.id)) return false;
      seen.add(item.id); return true;
    });
    const records = canonical.map(item => ({
      id: item.id, kind: 'object', domain: TYPES[item.type][0], type: TYPES[item.type][1],
      name: text(item.title, `Untitled ${TYPES[item.type][1].toLowerCase()}`),
      stage: text(item.lifecycle?.stage) || text(item.state, 'State unavailable'),
      status: 'unavailable', summary: text(item.lifecycle?.status) || text(item.state, 'State unavailable'),
      related: (Array.isArray(item.related) ? item.related : [])
        .filter(ref => canonical.some(other => other.id === ref?.id))
        .map(ref => ({ recordId: ref.id, label: 'Related record' })),
    }));
    const domains = DOMAINS.map(id => {
      const supplied = overview?.domains?.find(domain => domain.id === id);
      const own = records.filter(record => record.domain === id);
      const note = text(supplied?.summary?.compressed) || `${own.length} canonical records in this view`;
      records.push({ id: `domain:${id}`, kind: 'domain', domain: id,
        name: text(supplied?.label) || id[0].toUpperCase() + id.slice(1), summary: note });
      return { id, label: text(supplied?.label) || id[0].toUpperCase() + id.slice(1),
        priority: ['monitored', 'normal', 'elevated', 'urgent'].includes(supplied?.priority) ? supplied.priority : 'unavailable',
        status: 'unavailable', note, objectPlural: 'records', summary: { compressed: note } };
    });
    return { id: tenant, name: text(name).trim() || `Workspace ${tenant}`,
      overview: { domains, links: [] }, records,
      objectives: canonical.filter(item => item.type === 'strategic_objective').map(item => ({
        id: item.id, title: text(item.title, 'Untitled objective'), progress: null,
        owner: 'Owner unavailable in this projection',
        blockers: [...(item.missing || []), ...(item.uncertainty || [])].filter(value => typeof value === 'string').map(value => value.replaceAll('_', ' ')),
        related: (item.related || []).filter(ref => canonical.some(other => other.id === ref?.id)).map(ref => ref.id),
      })) };
  }

  function layout(value) {
    const input = value && typeof value === 'object' ? value : {};
    return {
      fieldMode: ['docked', 'expanded', 'minimized'].includes(input.fieldMode) ? input.fieldMode : 'docked',
      fieldDock: ['top', 'bottom', 'left', 'right'].includes(input.fieldDock) ? input.fieldDock : 'top',
      fieldRatio: finite(input.fieldRatio, 0.48, 0.3, 0.65),
      fieldView: { x: finite(input.fieldView?.x, 0, -3000, 3000), y: finite(input.fieldView?.y, 0, -3000, 3000), zoom: finite(input.fieldView?.zoom, 1, 0.7, 1.6) },
      lens: ['operations', 'entities', 'objectives'].includes(input.lens) ? input.lens : 'operations',
      fieldFocus: DOMAINS.includes(input.fieldFocus) ? input.fieldFocus : null,
      panels: ['details', 'investigation'].map((id, index) => {
        const panel = Array.isArray(input.panels) ? input.panels.find(item => item?.id === id) || {} : {};
        return { id, dock: ['left', 'right', 'top', 'bottom', 'floating'].includes(panel.dock) ? panel.dock : index ? 'right' : 'left',
          x: finite(panel.x, 20 + index * 30, 0, 4000), y: finite(panel.y, 20 + index * 30, 0, 3000),
          width: finite(panel.width, 400, 300, 1600), height: finite(panel.height, 300, 220, 1200),
          minimized: panel.minimized === true, maximized: panel.maximized === true };
      }),
    };
  }
  return Object.freeze({ build, layout });
}));
