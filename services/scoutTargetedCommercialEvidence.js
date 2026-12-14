'use strict';

// SCOUT-P0-032. Conservative, source-linked interpretation of official pages.
// No network, database, provider, model, persistence or outbound dependency.
const { ANCHOR_FACILITY_TIERS } = require('../config/anchorFacilityTiers');
const { extractRelevantLinks } = require('../utils/websiteEnrichmentCrawl');
const { extractFindings } = require('./scoutCommercialEvidenceCollection');

const TARGET_CITIES = ANCHOR_FACILITY_TIERS.scope.cities;
const CLEANING = /\b(?:janitorial|commercial cleaning|facility cleaning|cleaning services?)\b/i;
const PROCUREMENT = /\b(?:procurement|purchasing|supplier|vendor|request for proposals?|\bRFP\b|invitation to bid)\b/i;
const LINK_RE = /\b(?:contact|locations?|facilit(?:y|ies)|operations|management|about|parent|ownership|procurement|purchasing|vendors?|suppliers?|bids?|contracts?|RFP|cleaning|janitorial)\b/i;
const PATHS = Object.freeze({
  geography: ['/contact', '/locations'],
  purchasing_authority: ['/procurement', '/purchasing'],
  procurement_relationship: ['/vendors', '/suppliers'],
  service_scope: ['/bids', '/contracts'],
  facility_suitability: ['/facilities', '/about'],
  commercial_relevance: ['/services'],
  buying_signal: ['/rfp'],
});
const norm = value => String(value || '').toLowerCase().replace(/&(?:amp|#38);/gi, '&')
  .replace(/[^a-z0-9]+/g, ' ').replace(/\s+/g, ' ').trim();
const streetNorm = value => norm(value)
  .replace(/\b(\d+)\s+([nsew])\b/g, '$1$2')
  .replace(/\b(?:drive|dr)\b/g, 'dr')
  .replace(/\b(?:street|st)\b/g, 'st')
  .replace(/\b(?:road|rd)\b/g, 'rd')
  .replace(/\b(?:avenue|ave)\b/g, 'ave')
  .replace(/\b(?:boulevard|blvd)\b/g, 'blvd')
  .replace(/\b(?:parkway|pkwy)\b/g, 'pkwy');
const excerpt = value => String(value || '').replace(/\s+/g, ' ').trim().slice(0, 400).trim();
const segmentFor = candidate => candidate.vertical === 'restaurant_foh' ? 'restaurant_foh' : 'managed_facilities';

function identityContext(candidate) {
  const facility = candidate.retainedEvidence?.facilityDecision?.procurement || {};
  const aliases = candidate.retainedEvidence?.businessEvidence?.verifiedAliases || [];
  const names = [candidate.company, facility.name, ...aliases.filter(x => x?.verified === true
    && x.sourceUrl && x.observedAt && x.facilityId === facility.facilityId).map(x => x.name)]
    .map(norm).filter(x => x.length >= 8);
  const address = String(facility.address || candidate.location || '');
  const street = streetNorm(address.split(',')[0]);
  const cities = TARGET_CITIES.filter(city => new RegExp(`\\b${city}\\b`, 'i').test(address));
  return { facilityId: facility.facilityId || null, names: [...new Set(names)], street,
    city: cities.length === 1 ? cities[0] : null, state: /\bNH\b|New Hampshire/i.test(address) ? 'NH' : null,
    segment: segmentFor(candidate) };
}

function textBlocks(html) {
  return String(html || '').replace(/<(?:script|style|template|svg)\b[^>]*>[\s\S]*?<\/\s*(?:script|style|template|svg)\s*>/gi, ' ')
    .replace(/<(nav|header|footer)\b[^>]*>[\s\S]*?<\/\1>/gi, ' ')
    .replace(/<\/?(?:p|li|h[1-6]|address|section|article|br|div|tr)\b[^>]*>/gi, '\n')
    .replace(/<[^>]+>/g, ' ').replace(/&nbsp;|&#160;/gi, ' ').replace(/&amp;|&#38;/gi, '&')
    .replace(/&mdash;|&#8212;/gi, ' — ').replace(/&ndash;|&#8211;/gi, ' – ')
    .split(/\n+|(?<=[.!?])\s+/).map(excerpt).filter(x => x.length >= 16);
}

function resolveFacilityIdentity(candidate, statement) {
  const context = identityContext(candidate), text = norm(statement);
  const nameMatch = context.names.some(name => text.includes(name));
  const addressMatch = Boolean(context.street.length >= 8 && context.city && context.state
    && ` ${streetNorm(statement)} `.includes(` ${context.street} `) && text.includes(norm(context.city))
    && /\bNH\b|New Hampshire/i.test(statement));
  return { ...context, status: nameMatch || addressMatch ? 'matched' : 'unresolved',
    basis: nameMatch ? 'facility_name_or_verified_alias' : addressMatch ? 'street_city_state' : null,
    premisesMatched: addressMatch };
}

function evidencedEducationCategory(statement) {
  const earlyProgram = /\b(?:infants?|toddlers?|preschool|pre[ -]?k(?:indergarten)?|early (?:learning|childhood)|child\s?care|day\s?care)\b/i.test(statement)
    || /\b[2-5][ -]?(?:year|yr)[ -]?olds?\b/i.test(statement);
  if (earlyProgram) return 'early_learning';
  // A school name, Montessori label, or institutional affiliation does not
  // establish whether the premises is an early learning or K-12 facility.
  const schoolProgram = /\b(?:elementary|middle school|high school|secondary school|k[ -]?12|grades?\s+[1-9])\b/i.test(statement);
  return schoolProgram ? 'school' : null;
}

function reconciledClassification(fact) {
  if (fact.kind !== 'facility_classification' || fact.scope.category !== 'school') return fact;
  const category = evidencedEducationCategory(fact.statement);
  return category ? { ...fact, scope: { ...fact.scope, category } } : null;
}

function planResearch(candidate, missingEvidence = []) {
  const unresolved = new Set(missingEvidence);
  const ordered = ['purchasing_authority', 'procurement_relationship', 'service_scope',
    'geography', 'facility_suitability', 'commercial_relevance', 'buying_signal'];
  const purposes = ordered.filter(kind => unresolved.has(kind) || kind === 'buying_signal' && unresolved.has('service_scope'));
  // Use at most one speculative path per distinct evidence need. Discovered
  // official links are always considered before these fallback guesses.
  const fallbackPaths = [...new Set(['purchasing_authority', 'service_scope', 'geography', 'facility_suitability']
    .filter(kind => purposes.includes(kind)).map(kind => PATHS[kind][0]))].slice(0, 4);
  return { candidateId: candidate.id, purposes, fallbackPaths, homepageFirst: true,
    segment: segmentFor(candidate) };
}

function rankLink(url, missingEvidence) {
  let value;
  try { value = decodeURIComponent(url.pathname).toLowerCase(); } catch { return 0; }
  if (/\b(?:rfp|bids?|tender|solicitation|contracts?)\b/.test(value)) return missingEvidence.includes('service_scope') ? 100 : 45;
  if (/\b(?:procurement|purchasing|vendors?|suppliers?)\b/.test(value)) return 95;
  if (/\b(?:contact|locations?)\b/.test(value)) return missingEvidence.includes('geography') ? 90 : 45;
  if (/\b(?:facilit|operations|management|ownership|parent)\b/.test(value)) return 80;
  if (/\b(?:about|services)\b/.test(value)) return 70;
  return 0;
}

function discoverPlannedLinks(html, baseUrl, officialHost, missingEvidence = []) {
  return extractRelevantLinks(html, baseUrl, officialHost, LINK_RE)
    .filter(href => !/\.pdf(?:$|[?#])/i.test(href))
    .map(href => ({ href, priority: rankLink(new URL(href), missingEvidence) }))
    .filter(link => link.priority > 0)
    .sort((a, b) => b.priority - a.priority || a.href.localeCompare(b.href))
    .map(link => link.href);
}

function buyerFrom(statement, identity) {
  if (!CLEANING.test(statement) || identity.status !== 'matched') return null;
  const centralized = statement.match(/\b(?:janitorial|cleaning|facility) services?\s+(?:for|at)\s+.+?\s+(?:are|is)\s+(?:purchased|procured|managed)\s+centrally\s+by\s+([A-Za-z][A-Za-z0-9&.' -]{2,70})(?:[.;]|$)/i)
    || statement.match(/\b([A-Za-z][A-Za-z0-9&.' -]{2,70})\s+procurement department\s+(?:purchases|procures|manages)\s+(?:janitorial|cleaning|facility) services?\s+for\s+/i);
  if (centralized) {
    const name = centralized[1].replace(/^(?:the|by)\s+/i, '').trim();
    if (name.length < 3) return null;
    const organizationId = `org:${norm(name)}`;
    return { kind: 'centralized', authorityId: organizationId, organizationId, name };
  }
  if (/\b(?:purchases|procures|contracts for)\s+(?:its|their)\s+own\s+(?:janitorial|cleaning|facility) services?\b/i.test(statement))
    return { kind: 'independent', authorityId: `facility:${identity.facilityId}`, organizationId: null,
      name: 'facility purchasing office' };
  return null;
}

function extractCommercialFindings(candidate, page) {
  const base = extractFindings(candidate, page);
  const identity = identityContext(candidate);
  const findings = base.findings.map(reconciledClassification).filter(Boolean).map(fact => ({ ...fact,
    scope: { ...fact.scope, city: identity.city, state: identity.state, segment: identity.segment } }));
  const unresolved = [...base.unresolved];
  if (!findings.some(fact => fact.kind === 'facility_classification')) {
    const prose = textBlocks(page.body).join(' ');
    const position = prose.toLowerCase().indexOf(String(candidate.company).toLowerCase());
    const statement = position < 0 ? '' : excerpt(prose.slice(position));
    const category = evidencedEducationCategory(statement);
    if (category && identity.facilityId && resolveFacilityIdentity(candidate, statement).status === 'matched') {
      findings.push({ subjectId: candidate.id, source: 'company_website', ref: page.url,
        sourceUrl: page.url, observedAt: page.retrievedAt, statement, finding: 'affirmed',
        kind: 'facility_classification', scope: { facilityId: identity.facilityId, category,
          geographicScope: 'not_verified_by_this_source', serviceScope: 'not_verified_by_this_source',
          purchasingAuthorityRelationship: 'not_verified_by_this_source', city: identity.city,
          state: identity.state, segment: identity.segment } });
    }
  }
  if (findings.some(fact => fact.kind === 'facility_classification')) {
    const stale = unresolved.indexOf('facility_classification_not_supported');
    if (stale >= 0) unresolved.splice(stale, 1);
  } else if (base.findings.some(fact => fact.kind === 'facility_classification')
    || /montessori/i.test(candidate.company))
    unresolved.push('facility_classification_ambiguous');
  if (!identity.facilityId) return { findings, unresolved: [...unresolved, 'facility_identity_missing'] };
  const blocks = textBlocks(page.body);
  const buyers = [...new Map(blocks.map(statement => {
    const match = resolveFacilityIdentity(candidate, statement);
    const buyer = buyerFrom(statement, match);
    return buyer ? [buyer.authorityId, buyer] : null;
  }).filter(Boolean)).values()];
  const pageBuyer = buyers.length === 1 ? buyers[0] : null;
  for (const statement of blocks) {
    const match = resolveFacilityIdentity(candidate, statement);
    if (match.status !== 'matched') continue;
    const source = /\b(?:request for proposals?|\bRFP\b|invitation to bid|solicitation)\b/i.test(statement)
      ? 'public_procurement' : 'company_website';
    const scope = { facilityId: identity.facilityId, city: identity.city, state: identity.state,
      segment: identity.segment };
    const fact = (kind, more = {}) => ({ subjectId: candidate.id, source, ref: page.url,
      sourceUrl: page.url, observedAt: page.retrievedAt, statement: excerpt(statement),
      finding: 'affirmed', kind, scope: { ...scope, ...more.scope },
      ...(more.procurementAuthorityId ? { procurementAuthorityId: more.procurementAuthorityId } : {}) });
    if (match.premisesMatched && identity.city && identity.state)
      findings.push(fact('geography'));
    if (/\b(?:has|contains|includes|operates)\b.{0,80}\b(?:classrooms?|exam rooms?|office suites?|dining (?:room|area)|front.of.house|commercial kitchens?|square.feet)\b/i.test(statement))
      findings.push(fact('facility_suitability'));
    const buyer = buyerFrom(statement, match);
    if (buyer) {
      const buyerScope = { procurementAuthorityId: buyer.authorityId,
        ...(buyer.organizationId ? { organizationId: buyer.organizationId } : {}) };
      findings.push(fact('procurement_relationship', { procurementAuthorityId: buyer.authorityId,
        scope: { ...buyerScope, relationship: buyer.kind } }));
      findings.push(fact('purchasing_authority', { procurementAuthorityId: buyer.authorityId,
        scope: buyerScope }));
    }
    const explicitScope = CLEANING.test(statement) && /\b(?:scope|contract|services? (?:include|cover|required)|request for proposals?|\bRFP\b|invitation to bid)\b/i.test(statement);
    const restaurantFront = /\b(?:front.of.house|dining (?:room|area)|customer (?:area|space))\b/i.test(statement);
    const restaurantBack = /\b(?:kitchen|back.of.house|food preparation|hood cleaning)\b/i.test(statement);
    if (explicitScope && (identity.segment !== 'restaurant_foh' || restaurantFront && !restaurantBack)) {
      const scopeBuyer = buyer || pageBuyer;
      const buyerScope = scopeBuyer ? { procurementAuthorityId: scopeBuyer.authorityId,
        ...(scopeBuyer.organizationId ? { organizationId: scopeBuyer.organizationId } : {}) } : {};
      findings.push(fact('service_scope', { procurementAuthorityId: scopeBuyer?.authorityId,
        scope: buyerScope }));
      findings.push(fact('commercial_relevance', { procurementAuthorityId: scopeBuyer?.authorityId,
        scope: buyerScope }));
      const deadline = statement.match(/\b(?:due|deadline|open until)\s+(?:on\s+)?([A-Za-z]+\s+\d{1,2},?\s+\d{4}|\d{4}-\d{2}-\d{2})\b/i);
      if (/\b(?:request for proposals?|\bRFP\b|solicitation|bids?)\b/i.test(statement)
        && deadline && Date.parse(deadline[1]) > Date.parse(page.retrievedAt))
        findings.push(fact('buying_signal', { procurementAuthorityId: scopeBuyer?.authorityId,
          scope: buyerScope }));
      else if (/\b(?:request for proposals?|\bRFP\b|solicitation|bids?)\b/i.test(statement))
        unresolved.push('solicitation_current_status_unverified');
    } else if (/\b(?:opening|expansion|expanded|new facility)\b/i.test(statement)) {
      unresolved.push('operational_change_without_cleaning_procurement');
    }
  }
  return { findings, unresolved: [...new Set(unresolved)] };
}

function dedupeFindings(existing, incoming) {
  const signature = fact => JSON.stringify([fact.kind, fact.finding, fact.scope, fact.procurementAuthorityId || null]);
  const seen = new Set(existing.map(signature));
  return incoming.filter(fact => { const key = signature(fact); if (seen.has(key)) return false; seen.add(key); return true; });
}

module.exports = { identityContext, resolveFacilityIdentity, planResearch, discoverPlannedLinks,
  extractCommercialFindings, dedupeFindings, textBlocks };
