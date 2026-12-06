'use strict';

/**
 * SPEC-OUTCOME-UI-002 — pure preview presentation (browser + Node tests).
 * Does not mutate intent or call APIs.
 */

(function attachOperatorOutcomePreview(moduleRef, root) {
  const DERIVED_PROVENANCE = 'DERIVED_FROM_CONFIRMED_OUTCOME';
  const OPERATOR_PROVENANCE = 'OPERATOR_REPORTED';

  const ACQUISITION_LABELS = Object.freeze({
    google_ads: 'Google Ads',
    website_walkthrough: 'Website walkthrough',
    first_party: 'First party',
  });

  function humanizeToken(value) {
    const text = String(value || '').trim();
    if (!text) return '';
    return text
      .replace(/_/g, ' ')
      .replace(/\b\w/g, (c) => c.toUpperCase());
  }

  function formatAcquisitionContext(preview = {}) {
    const raw = preview.attribution?.leadSource
      || preview.matched?.attribution?.leadSource
      || preview.matched?.source
      || null;
    if (!raw) {
      return {
        primary: 'On file',
        subtitle: preview.attribution?.preserved ? 'Preserved from original lead' : null,
        preserved: Boolean(preview.attribution?.preserved),
        raw: null,
      };
    }
    const primary = ACQUISITION_LABELS[raw] || humanizeToken(raw);
    return {
      primary,
      subtitle: 'Preserved from original lead',
      preserved: preview.attribution?.preserved !== false,
      raw,
    };
  }

  function extractDerivedIntermediateStates(steps = []) {
    return (steps || [])
      .filter((step) => step?.provenance?.kind === DERIVED_PROVENANCE)
      .map((step, idx) => {
        let label;
        if (step.from && step.to) {
          label = `${humanizeToken(step.from)} → ${humanizeToken(step.to)}`;
        } else if (step.to) {
          label = humanizeToken(step.to);
        } else {
          label = humanizeToken(step.action);
        }
        return {
          index: idx + 1,
          label,
          action: step.action || null,
          from: step.from || null,
          to: step.to || null,
          provenanceKind: DERIVED_PROVENANCE,
          provenanceNote: 'Derived from confirmed outcome · Not independently observed',
        };
      });
  }

  function formatMoneyField(field) {
    if (!field) return { text: 'Unknown', unknown: true, status: 'UNKNOWN' };
    if (field.status === 'UNKNOWN' || field.display === 'UNKNOWN') {
      return { text: 'Unknown', unknown: true, status: 'UNKNOWN' };
    }
    return {
      text: field.display || 'Unknown',
      unknown: false,
      status: field.status || 'KNOWN',
    };
  }

  function monetaryPreviewRows(requestedOutcome, monetary = {}) {
    const outcome = String(requestedOutcome || '').toUpperCase();
    const defs = [
      { key: 'quotedValue', label: 'Quoted', outcomes: new Set(['QUOTED', 'BOOKED', 'COMPLETED', 'PAID']) },
      { key: 'bookedValue', label: 'Booked', outcomes: new Set(['BOOKED', 'COMPLETED', 'PAID']) },
      { key: 'completedValue', label: 'Completed', outcomes: new Set(['COMPLETED', 'PAID']) },
      { key: 'collectedRevenue', label: 'Collected', outcomes: new Set(['PAID']) },
    ];
    return defs
      .filter((d) => d.outcomes.has(outcome))
      .map((d) => {
        const formatted = formatMoneyField(monetary[d.key]);
        return { ...d, ...formatted };
      });
  }

  function buildLifecycleChangeSummary(preview = {}) {
    const current = preview.current?.lifecycle || null;
    const confirmed = preview.proposed?.lifecycle || null;
    const path = Array.isArray(preview.proposed?.path) ? preview.proposed.path : [];
    const derived = extractDerivedIntermediateStates(preview.proposed?.steps);
    const chain = [];
    if (path.length >= 2) {
      for (let i = 0; i < path.length; i += 1) {
        const state = path[i];
        const isLast = i === path.length - 1;
        const isDerived = !isLast && derived.some((d) => humanizeToken(d.to).toLowerCase() === humanizeToken(state).toLowerCase()
          || humanizeToken(d.from).toLowerCase() === humanizeToken(state).toLowerCase());
        chain.push({
          state: humanizeToken(state),
          raw: state,
          kind: isLast ? 'confirmed' : (isDerived ? 'derived' : 'observed'),
        });
      }
    } else if (current && confirmed) {
      chain.push({ state: humanizeToken(current), raw: current, kind: 'observed' });
      if (current !== confirmed) {
        chain.push({ state: humanizeToken(confirmed), raw: confirmed, kind: 'confirmed' });
      }
    }
    return {
      currentObserved: current ? humanizeToken(current) : '—',
      requestedConfirmed: confirmed ? humanizeToken(confirmed) : '—',
      chain,
      pathLabel: preview.proposed?.pathLabel || null,
    };
  }

  function buildPreviewPresentation(session = {}) {
    const preview = session.preview || {};
    const intent = session.intent || {};
    return {
      prospectLabel: preview.matched?.label || preview.matched?.prospectId || null,
      acquisition: formatAcquisitionContext(preview),
      lifecycle: buildLifecycleChangeSummary(preview),
      derivedIntermediateStates: extractDerivedIntermediateStates(preview.proposed?.steps),
      monetaryRows: monetaryPreviewRows(intent.requestedOutcome, preview.monetary),
      operatorReported: intent.requestedOutcome || null,
      operatorStatement: intent.provenance?.operatorStatement || intent.operatorStatement || null,
      notes: intent.notes || null,
      effectiveDate: intent.effectiveDate || null,
    };
  }

  const api = {
    DERIVED_PROVENANCE,
    OPERATOR_PROVENANCE,
    humanizeToken,
    formatAcquisitionContext,
    extractDerivedIntermediateStates,
    formatMoneyField,
    monetaryPreviewRows,
    buildLifecycleChangeSummary,
    buildPreviewPresentation,
  };

  root.OperatorOutcomePreview = api;
  if (moduleRef && moduleRef.exports) {
    moduleRef.exports = api;
  }
})(typeof module !== 'undefined' ? module : null, typeof globalThis !== 'undefined' ? globalThis : {});