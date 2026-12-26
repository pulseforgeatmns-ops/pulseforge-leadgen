'use strict';

const { buildStructuredResponse } = require('./WorkspaceTypes');

const SOURCES = Object.freeze({ strategic_objective: 'operator_objectives',
  executable_mission: 'acquisition_mission', prospect: 'prospect_workspace' });
// Deliberately narrow: mixed, review and operational requests stay with the
// established owners, even when they mention the spatial selection.
function spatialReadIntent(question) {
  const q = String(question || '').trim();
  if (/\b(approve|approval|review|execute|execution|run|start|resume|pause|stop|send|draft|write|create|update|change|edit|delete|remove|advance|promote|launch|schedule|grant|authorize|confirm|reject|research|discover|enrich|refresh|verify|validate|lookup|look up|email|text|call|book|dispatch|retry|cancel|publish|post|export|assign|reserve|prepare|deactivate|activate|connect|reset|generate)\b/i.test(q)
      || /[;\n]|\b(and then|then|also|after that)\b/i.test(q)) return null;
  if (!/\b(selected|pinned|linked company|this record|that record|these records)\b/i.test(q)) return null;
  if (!/\b(summarize|summarise|summary|describe|explain|compare|comparison|what|which|how|is|are|show|tell)\b/i.test(q)) return null;
  return /\b(compare|comparison|versus|vs)\b/i.test(q) ? 'compare' : 'inspect';
}

function validRecord(record, tenant) {
  return record && Object.hasOwn(SOURCES, record.type) && SOURCES[record.type] === record.source?.system
    && record.source?.provenance === 'stored_record'
    && typeof record.source.recordId === 'string' && record.source.recordId.length > 0
    && record.id === `${tenant}:${record.type}:${record.source.recordId}`
    && record.lifecycle && typeof record.lifecycle === 'object'
    && Array.isArray(record.missing) && Array.isArray(record.uncertainty);
}
function name(record) { return record.title || 'Untitled stored record'; }
function source(record) { return `${record.source.system} / ${record.source.recordId}`; }
function value(v) { return v == null || v === '' ? 'unavailable' : String(v); }
function describe(record, role) {
  return `${role}: ${name(record)} [${record.id}]. Source: ${source(record)}. `
    + `Stored type: ${record.type}; state: ${value(record.state)}; lifecycle status: ${value(record.lifecycle.status)}; stage: ${value(record.lifecycle.stage)}. `
    + `Projection verification status: ${value(record.verification)}. `
    + `Recorded uncertainty: ${record.uncertainty.length ? record.uncertainty.join(', ') : 'no entries supplied (not proof of certainty)'}. `
    + `Missing-information markers: ${record.missing.length ? record.missing.join(', ') : 'no entries supplied (not proof of completeness)'}.`;
}
function response(answer, records = [], unavailable = [], reason = 'canonical_spatial_read') {
  const structured = buildStructuredResponse({ answer,
    supportingEvidence: records.map(({ record, role }) => ({ id: record.id,
      recordRef: record.id, recordId: record.source.recordId,
      sourceType: record.source.system, sourceKind: 'stored_record', epistemic: 'recorded',
      retrievalStatus: 'available', summary: describe(record, role),
      limitations: [...record.missing, ...record.uncertainty] })),
    relatedEntities: records.map(({ record }) => ({ id: record.id, type: record.type, name: name(record) })),
    recommendedActions: [], nextInvestigations: [],
    metadata: { spatialInvestigation: true, unavailable,
      sourceStatuses: Object.fromEntries(records.map(({ record }) => [record.id, { status: 'available', source: record.source.system }])) } });
  return { structured, prose: answer, reason };
}
function clarify(message) { return response(message, [], ['requested_subject'], 'spatial_subject_unavailable'); }

// rawContext is the current HTTP request's 007U-hydrated envelope. Callers must
// not substitute session.context here. No SQL, provider, history or DOM reads.
function investigateSpatialSelection(question, rawContext) {
  const intent = spatialReadIntent(question);
  if (!intent) return null;
  const context = rawContext?.spatialWorkspace;
  if (!context || context.version !== 'living_workspace_context.v1' || context.readOnly !== true
      || !context.actorId || String(context.tenantId) !== String(rawContext.tenantId)
      || !Array.isArray(context.panels)) {
    return clarify('Current authorized spatial context is unavailable. Select a record and ask again; earlier conversation or briefing content cannot supply its facts.');
  }
  const q = question.toLowerCase();
  const selected = context.selected;
  const pins = context.panels.filter(panel => panel.pinned && panel.record);
  if ((selected && !validRecord(selected, context.tenantId))
      || pins.some(panel => !validRecord(panel.record, context.tenantId))) {
    return clarify('The requested record or its canonical source is unavailable in the current authorized workspace.');
  }
  const refs = question.match(/\b\d+:(?:prospect|strategic_objective|executable_mission|company):[a-z\d_-]+/gi) || [];
  const allowed = new Set([selected?.id, ...pins.map(panel => panel.record.id)]);
  if (refs.some(ref => !allowed.has(ref))) return clarify('That record reference is not an available selected or pinned record in this workspace. Which authorized record do you mean?');
  // A company detail is not the selected prospect or its pinned anchor. Its
  // limited projection does not supply lifecycle or operational evidence.
  if (/\blinked company\b/.test(q)) {
    return clarify('A linked-company view is separate from its selected prospect and pinned anchor. This context supplies only the company identity and relationship, not company lifecycle evidence. Which selected or pinned record should I investigate?');
  }
  if (!/\bselected\b/.test(q) && !/\bpinned\b/.test(q)) {
    return clarify('Which record do you mean: the current selection, pinned Details, or pinned Investigation? A linked-company view is a separate subject.');
  }
  function pinned() {
    const panelIds = ['details', 'investigation'].filter(id => new RegExp('\\b' + id + '\\b').test(q));
    let matches = pins;
    if (panelIds.length) matches = pins.filter(panel => panelIds.includes(panel.id));
    else {
      const named = pins.filter(panel => refs.includes(panel.record.id)
        || (panel.record.title && q.includes(panel.record.title.toLowerCase())));
      if (named.length) matches = named;
      else if (!/\bpinned(?:\s+(?:record|panel|one))?(?:\s+(?:with|to|against|versus|and)\s+(?:the\s+)?selected(?:\s+record)?)?\s*[?.!]*$/.test(q)) matches = [];
    }
    const unique = [...new Map(matches.map(panel => [panel.record.id, panel])).values()];
    return unique.length === 1 ? unique[0] : null;
  }
  const left = /\bselected\b/.test(q) ? selected : null;
  const pin = /\bpinned\b/.test(q) ? pinned() : null;
  if ((/\bselected\b/.test(q) && !left) || (/\bpinned\b/.test(q) && !pin)) {
    return clarify('The selected or identified pinned record is unavailable or ambiguous. Specify the selected record, pinned Details, or pinned Investigation.');
  }
  if (intent === 'compare' && (!left || !pin)) {
    return clarify('Please identify both the selected record and one pinned record (Details, Investigation, or its canonical name/ID) to compare.');
  }
  const records = left ? [{ record: left, role: 'Selected record' }] : [];
  if (pin && (!left || intent === 'compare')) records.push({ record: pin.record, role: `Pinned ${pin.id}` });
  if (intent !== 'compare' && left && pin && left.id !== pin.record.id) {
    return clarify('The selection and pinned record are different subjects. Which record should I summarize, or would you like an explicit comparison?');
  }
  const unavailable = records.flatMap(({ record }) => [...record.missing.map(field => `${record.id}: ${field}`),
    ...['state', 'lifecycle.status', 'lifecycle.stage'].filter(field => {
      const v = field.startsWith('lifecycle.') ? record.lifecycle[field.slice(10)] : record[field];
      return v == null || v === '';
    }).map(field => `${record.id}: ${field}`)]);
  let answer = records.map(({ record, role }) => describe(record, role)).join('\n\n');
  if (intent === 'compare') {
    if (left.id === pin.record.id) answer += '\nBoth presentation references point to the same canonical record, not two independent records.';
    const fields = [['type', r => r.type], ['name', r => r.title], ['state', r => r.state],
      ['lifecycle status', r => r.lifecycle.status], ['stage', r => r.lifecycle.stage],
      ['verification marker', r => r.verification === 'unsupported' ? null : r.verification]];
    const compared = [], omitted = [];
    for (const [field, read] of fields) {
      const a = read(left), b = read(pin.record);
      if (a == null || a === '' || b == null || b === '') { omitted.push(field); continue; }
      compared.push(`${field}: selected [${left.id}] = ${a}; pinned [${pin.record.id}] = ${b}.`);
    }
    answer += '\n\nShared available fields:\n' + compared.join('\n');
    if (omitted.length) { answer += '\nNot compared (unavailable for one or both records): ' + omitted.join(', ') + '.'; unavailable.push(...omitted); }
    if (left.type !== pin.record.type) answer += '\nDifferent record types retain their own lifecycle meanings; no operational equivalence is inferred.';
  }
  answer += '\n\nOnly the current canonical projection is used. Unprojected facts and verified outcomes remain unavailable. Stored verification or completion does not establish operational readiness, eligibility, approval, execution or delivery.';
  return response(answer, records, unavailable);
}

module.exports = { investigateSpatialSelection, spatialReadIntent };
