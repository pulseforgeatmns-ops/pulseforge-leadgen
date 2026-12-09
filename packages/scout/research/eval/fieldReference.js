'use strict';

const fs = require('node:fs');
const crypto = require('node:crypto');

const sha = bytes => crypto.createHash('sha256').update(bytes).digest('hex');
const CATEGORIES = new Set(['opening_or_expansion', 'regulatory_or_compliance',
  'construction_turnover_or_occupancy', 'hiring_shortage', 'active_purchasing_or_renewal']);
const ROLES = new Set(['operator', 'tenant', 'landlord', 'contractor', 'property_manager', 'parent', 'other', 'unresolved']);
const DISPOSITIONS = new Set(['qualified', 'hold', 'reject', 'duplicate', 'source_insufficient']);
const TERRITORY = new Set(['manchester', 'bedford', 'londonderry', 'hooksett', 'auburn', 'goffstown', 'nashua', 'merrimack']);
const phrase = value => String(value || '').normalize('NFKC').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();

function parseLabelResponse(response) {
  if (typeof response !== 'string') throw new Error('label_response_missing');
  const trimmed = response.trim();
  const fence = /^```json[ \t]*\r?\n([\s\S]*?)\r?\n```$/i.exec(trimmed);
  if (trimmed.startsWith('```') && !fence) throw new Error('label_response_fence_invalid');
  const body = fence ? fence[1].trim() : trimmed;
  if (body.includes('```')) throw new Error('label_response_multiple_fences');
  const parsed = JSON.parse(body);
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('label_response_not_object');
  return parsed;
}
const MONTHS = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august',
  'september', 'october', 'november', 'december'];
function dateAppears(text, iso) {
  if (!/^20\d\d-\d\d-\d\d$/.test(iso || '')) return false;
  const [year, month, day] = iso.split('-');
  const m = Number(month), d = Number(day);
  const parsed = new Date(`${iso}T00:00:00Z`);
  if (!Number.isFinite(parsed.getTime()) || parsed.toISOString().slice(0, 10) !== iso) return false;
  const lower = String(text).toLowerCase();
  if (new RegExp(`\\b${year}[-/]0?${m}[-/]0?${d}\\b|\\b0?${m}/0?${d}/${year}\\b`).test(lower)) return true;
  const name = MONTHS[m - 1];
  return new RegExp(`\\b(?:${name}|${name.slice(0, 3)})\\.?\\s+0?${d}(?:st|nd|rd|th)?,?\\s+${year}\\b`).test(lower);
}

function verifyCase(label, page, { requireExactDate = false } = {}) {
  const issues = [];
  const fail = code => issues.push(code);
  if (!label || label.id !== page.id || label.sourceSha256 !== page.source.textSha256) return ['source_identity_mismatch'];
  if (!['supported', 'none', 'ambiguous'].includes(label.eventStatus) || !Array.isArray(label.events)
    || !DISPOSITIONS.has(label.expectedDisposition)) fail('label_shape_invalid');
  if (!Array.isArray(label.events)) return issues;
  if (!Number.isFinite(label.confidence) || label.confidence < 0 || label.confidence > 1) fail('confidence_invalid');
  if (typeof label.sourceSufficient !== 'boolean') fail('source_sufficiency_missing');
  if (!Array.isArray(label.uncertainties)) fail('uncertainties_missing');
  if (typeof label.dispositionReason !== 'string' || !label.dispositionReason.trim()) fail('disposition_reason_missing');
  if (!['confirmed', 'excluded', 'unresolved'].includes(label.purchasingDecisionMaker?.certainty))
    fail('buyer_certainty_missing');
  if (label.eventStatus !== 'supported' && label.events.length) fail('unsupported_event_has_events');
  if (label.eventStatus === 'supported' && !label.events.length) fail('supported_event_missing');
  if (label.expectedDisposition === 'qualified' && label.eventStatus !== 'supported') fail('qualification_without_event');
  if (label.expectedDisposition === 'qualified' && !label.sourceSufficient) fail('insufficient_source_qualified');
  if (label.expectedDisposition === 'qualified' && label.purchasingDecisionMaker?.certainty !== 'confirmed')
    fail('buyer_not_confirmed');
  if (label.purchasingDecisionMaker?.certainty === 'confirmed') {
    const buyer = label.purchasingDecisionMaker;
    if (!buyer.organizationName || !Array.isArray(buyer.supportingQuotes) || !buyer.supportingQuotes.length
      || buyer.supportingQuotes.some(quote => !page.text.includes(quote)
        || !phrase(quote).includes(phrase(buyer.organizationName)))) fail('buyer_evidence_not_in_source');
  }
  for (const [index, event] of label.events.entries()) {
    const at = code => fail(`events[${index}].${code}`);
    if (!CATEGORIES.has(event.category)) at('category_invalid');
    if (!ROLES.has(event.actorRole)) at('role_invalid');
    if (!['stated_in_source', 'month_day_with_publication', 'relative_to_publication', 'not_stated'].includes(event.dateBasis))
      at('date_basis_invalid');
    if (!['established', 'excluded', 'unresolved'].includes(event.purchasingResponsibility)) at('purchasing_invalid');
    if (!Array.isArray(event.supportingQuotes) || !event.supportingQuotes.length) { at('quotes_missing'); continue; }
    const quotes = event.supportingQuotes;
    for (const quote of quotes) {
      if (typeof quote !== 'string' || quote.length < 12 || !page.text.includes(quote)) at('quote_not_in_source');
    }
    if (!Array.isArray(event.roleQuotes) || !event.roleQuotes.length
      || event.roleQuotes.some(quote => !page.text.includes(quote))) at('role_evidence_missing');
    const cited = phrase(quotes.join(' '));
    if (!event.organizationName || !cited.includes(phrase(event.organizationName))) at('organization_not_cited');
    if (!event.facilityIdentity || !cited.includes(phrase(event.facilityIdentity))) at('facility_not_cited');
    if (!event.city || !cited.includes(phrase(event.city))) at('geography_not_cited');
    if (event.state !== 'NH' || !TERRITORY.has(String(event.city || '').toLowerCase())) at('out_of_territory');
    if (event.eventDate === null) {
      if (requireExactDate) at('event_date_not_cited');
      if (label.expectedDisposition !== 'hold' || label.sourceSufficient !== false
        || event.dateBasis !== 'not_stated') at('unknown_date_not_held');
    } else if (!quotes.some(quote => dateAppears(quote, event.eventDate))) at('event_date_not_cited');
    if (event.purchasingResponsibility === 'established') {
      if (!event.purchasingDecisionMaker?.organizationName || !Array.isArray(event.purchasingDecisionMaker.supportingQuotes)
        || !event.purchasingDecisionMaker.supportingQuotes.length) at('buyer_evidence_missing');
      else if (event.purchasingDecisionMaker.supportingQuotes.some(quote => !page.text.includes(quote)
        || !phrase(quote).includes(phrase(event.purchasingDecisionMaker.organizationName)))) at('buyer_not_cited');
    }
    if (event.purchasingResponsibility === 'excluded' && (!Array.isArray(event.purchasingQuotes)
      || !event.purchasingQuotes.length || event.purchasingQuotes.some(quote => !page.text.includes(quote))))
      at('purchasing_exclusion_not_cited');
    if (!Array.isArray(event.relatedParties)) at('relationships_missing');
    else for (const related of event.relatedParties) {
      if (!related.organizationName || !ROLES.has(related.role)
        || !Array.isArray(related.supportingQuotes) || !related.supportingQuotes.length
        || related.supportingQuotes.some(quote => !page.text.includes(quote)
          || !phrase(quote).includes(phrase(related.organizationName)))) at('relationship_not_cited');
    }
    if (event.purchasingResponsibility !== 'established' && label.expectedDisposition === 'qualified')
      at('unconfirmed_buyer_qualified');
    if (label.expectedDisposition === 'qualified' && !['operator', 'tenant'].includes(event.actorRole))
      at('nonbuyer_role_qualified');
    if (/\b(?:no plans|never opened|did not open|cancelled|not yet approved)\b/i.test(quotes.join(' ')))
      at('possible_contradiction_requires_adjudication');
  }
  return [...new Set(issues)];
}

function freezeReference({ corpus, proposals, adjudications, outFile }) {
  if (proposals.status !== 'complete' || proposals.manifestSha256 !== corpus.manifestSha256
    || proposals.modelId !== 'claude-haiku-4-5' || proposals.promptVersion !== 'field-independent-label-v1'
    || proposals.rows?.length !== 24 || adjudications.manifestSha256 !== corpus.manifestSha256
    || adjudications.cases?.length !== 24) throw new Error('reference_inputs_incomplete');
  const decisions = new Map(adjudications.cases.map(row => [row.id, row]));
  if (decisions.size !== 24) throw new Error('adjudication_ids_duplicate');
  const cases = corpus.pages.map(page => {
    const proposal = proposals.rows.find(row => row.id === page.id);
    const decision = decisions.get(page.id);
    if (!proposal || proposal.sourceSha256 !== page.source.textSha256 || !decision
      || decision.sourceSha256 !== page.source.textSha256
      || !['accept', 'correct', 'unresolved'].includes(decision.resolution)
      || typeof decision.rationale !== 'string' || decision.rationale.length < 20)
      throw new Error(`adjudication_missing:${page.id}`);
    if (proposal.status !== 'received' || proposal.modelId !== proposals.modelId
      || proposal.promptVersion !== proposals.promptVersion || typeof proposal.response !== 'string')
      throw new Error(`proposal_provenance_invalid:${page.id}`);
    if (adjudications.spec === 'SPEC-SCOUT-P0-FIELD-ADJUDICATION-004'
      && (decision.originalResponseSha256 !== sha(Buffer.from(proposal.response))
        || JSON.stringify(decision.originalProposal) !== JSON.stringify(proposal.label)
        || JSON.stringify(decision.originalEvidenceIssues) !== JSON.stringify(proposal.evidenceIssues)
        || !Array.isArray(decision.exactSourceCitations) || !decision.exactSourceCitations.length
        || decision.exactSourceCitations.some(quote => typeof quote !== 'string' || !page.text.includes(quote))))
      throw new Error(`adjudication_provenance_invalid:${page.id}`);
    let parsed;
    try { parsed = parseLabelResponse(proposal.response); } catch { parsed = null; }
    if (JSON.stringify(parsed) !== JSON.stringify(proposal.label))
      throw new Error(`proposal_response_mismatch:${page.id}`);
    const label = decision.resolution === 'accept' ? proposal.label : decision.label;
    if (decision.resolution === 'unresolved' && label?.expectedDisposition !== 'hold')
      throw new Error(`uncertainty_not_held:${page.id}`);
    const issues = verifyCase(label, page);
    if (issues.length) throw new Error(`reference_evidence_invalid:${page.id}:${issues.join(',')}`);
    return label;
  });
  const positivePages = cases.filter(row => row.eventStatus === 'supported').length;
  const controlPages = cases.length - positivePages;
  const frozenAt = adjudications.frozenAt || new Date().toISOString();
  if (new Date(frozenAt).toISOString() !== frozenAt) throw new Error('reference_freeze_time_invalid');
  const reference = { spec: 'SPEC-SCOUT-P0-FIELD-SCORING-002', status: 'frozen', labelProvenance: 'AI-adjudicated',
    manifestSha256: corpus.manifestSha256, proposalsSha256: sha(Buffer.from(JSON.stringify(proposals))),
    adjudicationsSha256: sha(Buffer.from(JSON.stringify(adjudications))), frozenAt,
    balance: { supportedPositivePages: positivePages, negativeOrAmbiguousPages: controlPages,
      meetsTwelveAndTwelve: positivePages >= 12 && controlPages >= 12 }, cases };
  const bytes = Buffer.from(`${JSON.stringify(reference, null, 2)}\n`);
  fs.writeFileSync(outFile, bytes, { flag: 'wx', mode: 0o600 });
  return { reference, referenceSha256: sha(bytes) };
}

function loadReference(file, corpus) {
  const bytes = fs.readFileSync(file);
  const ref = JSON.parse(bytes);
  if (ref.status !== 'frozen' || ref.labelProvenance !== 'AI-adjudicated'
    || ref.manifestSha256 !== corpus.manifestSha256 || ref.cases?.length !== 24
    || new Set(ref.cases.map(row => row.id)).size !== 24
    || corpus.pages.some(page => verifyCase(ref.cases.find(row => row.id === page.id), page).length))
    throw new Error('ai_adjudicated_reference_invalid');
  const supported = ref.cases.filter(row => row.eventStatus === 'supported').length;
  if (supported < 12 || ref.cases.length - supported < 12
    || ref.balance?.supportedPositivePages !== supported
    || ref.balance?.negativeOrAmbiguousPages !== ref.cases.length - supported)
    throw new Error('reference_balance_shortfall');
  return { ref, referenceSha256: sha(bytes) };
}

module.exports = { parseLabelResponse, verifyCase, freezeReference, loadReference };
