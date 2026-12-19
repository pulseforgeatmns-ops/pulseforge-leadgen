'use strict';

const { invalidOutreachEmailReason } = require('./emailGuard');
const { emailDomain, isPersonalEmailProviderDomain, isContaminatedEmailDomain } = require('./canonicalEmailEligibility');
const { isGenericEmail } = require('./aoProspectRoutingConstants');
const { normalizeVertical } = require('./normalize');

function normalizedHaystack(contact = {}) {
  const title = String(contact.title || contact.job_title || contact.position || '').toLowerCase();
  const email = String(contact.email || contact.value || '').toLowerCase();
  return `${title} ${email}`.trim();
}

/**
 * Lower rank = stronger match against the ordered role vocabulary.
 * Returns null when no term matches.
 */
function rankContactAgainstRoleTerms(contact = {}, roleTerms = []) {
  const haystack = normalizedHaystack(contact);
  if (!haystack || !Array.isArray(roleTerms) || !roleTerms.length) return null;
  let best = null;
  for (let index = 0; index < roleTerms.length; index += 1) {
    const term = String(roleTerms[index] || '').trim().toLowerCase();
    if (!term) continue;
    if (haystack.includes(term)) {
      if (best == null || index < best) best = index;
    }
  }
  return best;
}

function usesOwnerIntentFallback(roleTerms = []) {
  return roleTerms.length === 1 && String(roleTerms[0] || '').toLowerCase() === 'owner';
}

/**
 * Pick the best provider contact for a bounded role intent. Never invents
 * addresses; optional legacy owner fallback to personal/any email only.
 */
function selectBestContactForRoleTerms(contacts = [], roleTerms = [], { ownerFallback = null } = {}) {
  const rows = (contacts || []).filter(row => String(row?.email || row?.value || '').trim());
  if (!rows.length) return null;

  const ranked = rows
    .map((row) => {
      const rank = rankContactAgainstRoleTerms(row, roleTerms);
      return rank == null ? null : { row, rank };
    })
    .filter(Boolean)
    .sort((left, right) => left.rank - right.rank);

  if (ranked.length) return ranked[0].row;

  const allowOwnerFallback = ownerFallback != null
    ? ownerFallback
    : usesOwnerIntentFallback(roleTerms);
  if (!allowOwnerFallback) return null;

  return rows.find(row => String(row.type || '').toLowerCase() === 'personal') || rows[0];
}

function hunterRowToContact(row = {}) {
  return {
    email: row.value || null,
    contact: `${row.first_name || ''} ${row.last_name || ''}`.trim(),
    title: row.position || null,
    type: row.type || null,
  };
}

function selectHunterDomainSearchMatch(emails = [], { titleIncludes = null, jobTitle = 'owner' } = {}) {
  const roleTerms = Array.isArray(titleIncludes) && titleIncludes.length
    ? titleIncludes
    : [jobTitle].filter(Boolean);
  const match = selectBestContactForRoleTerms(
    (emails || []).map(hunterRowToContact),
    roleTerms,
  );
  if (!match?.email) return null;
  const original = (emails || []).find(row => String(row.value || '').toLowerCase() === String(match.email).toLowerCase());
  if (!original) return null;
  return {
    contact: match.contact,
    email: match.email,
    title: match.title,
    sourceUrl: original.sources?.[0]?.uri || null,
  };
}

// Only the governed facility intent uses these title rules. A title ranks a
// contact for verification. It supplies no qualification or purchasing evidence.
const abbreviations = new Map(Object.entries({
  fac: 'facilities', facility: 'facilities', bldg: 'building', prop: 'property',
  maint: 'maintenance', whse: 'warehouse', mfg: 'manufacturing', ops: 'operations', operation: 'operations',
  mgr: 'manager', mngr: 'manager', mgmt: 'management', dir: 'director', dept: 'department',
  sr: 'senior', svp: 'senior vp', evp: 'executive vp', exec: 'executive',
  gen: 'general', gm: 'general manager', pres: 'president', supt: 'superintendent',
}));

function normalizedTitle(value) {
  return value.toLowerCase()
    .replace(/\b(?:c[.\s]+[eo][.\s]+o|[es]?[.\s]*v[.\s]+p|g[.\s]+m)\b/g, x => x.replace(/[.\s]/g, ''))
    .replace(/\b(owner|president|founder),\s+(?=ceo\b|president\b|owner\b)/g, '$1 and ')
    .replace(/[&/|]+/g, ' and ')
    .replace(/[^a-z0-9]+/g, ' ').trim()
    .replace(/\b[a-z]+\b/g, word => abbreviations.get(word) || word)
    .replace(/\bvice president\b/g, 'vp')
    .replace(/\bco (owner|founder)\b/g, '$1');
}

const responsibilities = new Map([
  ['facilities', 'facilities'], ['physical plant', 'facilities'],
  ['building', 'building'], ['buildings', 'building'], ['property', 'property'],
  ['maintenance', 'maintenance'], ['building maintenance', 'maintenance'],
  ['plant', 'plant'], ['manufacturing', 'plant'],
  ['plant general', 'plant'], ['warehouse', 'warehouse'], ['distribution center', 'warehouse'],
  ['operations', 'operations'], ['office', 'office'], ['business', 'general_management'],
  ['general', 'general_management'], ['procurement', 'procurement'], ['purchasing', 'purchasing'],
]);
const verticalPriorities = {
  manufacturer: ['plant', 'maintenance'], manufacturing: ['plant', 'maintenance'],
  warehouse: ['warehouse', 'maintenance'], property_manager: ['property', 'building'],
  commercial_office: ['office'], medical: ['office'], dental: ['office'],
  school: ['building', 'maintenance'], campus: ['building', 'maintenance'],
};
const leadership = new Map([
  ['chief', 0], ['vp', 1], ['head', 2], ['director', 2], ['manager', 3],
  ['superintendent', 3], ['supervisor', 4], ['lead', 4],
]);

function rankFacilityTitle(title, vertical) {
  // Match a full role, in either order. E.g. "Director, Operations" is
  // distinct from "Sales Operations Director" or "Assistant to the Director".
  const text = normalizedTitle(title);
  if (!text || /\b(?:assistant|asst|junior|jr|intern|former|retired|trainee|coordinator|technician|clerk|associate)\b/.test(text)) return null;
  const priority = Object.hasOwn(verticalPriorities, vertical) ? verticalPriorities[vertical] : [];
  let best = null;
  const consider = (category, rank) => {
    if (!best || rank < best.rank) best = {category, rank};
  };
  for (const role of text.split(/\s+and\s+/)) {
    if (/^(?:owner(?: operator)?|founder|cofounder|coowner|proprietor|managing partner|managing member)$/.test(role)) {
      consider('owner_founder', 50);
      continue;
    }
    if (/^(?:ceo|coo|chief (?:executive|operating|operations) officer|president|executive director|managing director)$/.test(role)) {
      consider('executive', /^(coo|chief oper)/.test(role) ? 20 : 51);
      continue;
    }
    const buyer = role.match(/^(?:chief )?(procurement|purchasing) (?:officer|agent)$/);
    if (buyer) {
      consider(buyer[1], role.startsWith('chief ') ? 30 : 39);
      continue;
    }
    const words = role.replace(/^(?:senior |executive |regional |district |corporate |global |national |area |site )+/, '').split(' ');
    const first = leadership.has(words[0]);
    const level = leadership.get(first ? words.shift() : words.pop());
    if (level == null) continue;
    const subject = words.join(' ').replace(/^(?:of |for |the )+/, '').replace(/ (?:management|department|operations)$/, '');
    const category = responsibilities.get(subject);
    if (!category) continue;
    const direct = ['facilities','building','property','maintenance'].includes(category);
    const relevant = priority.includes(category);
    // A specialist with direct responsibility wins over broader leadership.
    const tier = category === 'facilities' ? 0 : relevant ? 1 : direct ? 2 : 3;
    consider(category, tier * 10 + level * 2 - (role.startsWith('senior ') ? 1 : 0));
  }
  return best;
}

const sharedMailboxes = new Set([
  'operations','ops','facilities','facility','maintenance','building','management','manager','director',
  'procurement','purchasing','billing','reception','frontdesk','hr','jobs','careers','marketing','general',
  'webmaster','warehouse','owner','ceo','coo','president','founder','property','accounting','accounts',
  'enquiries','contactus','help','customersupport','inbox','dispatch','orders','staff','recruiting',
]);

const sharedType = type => /^(?:generic|role|group|shared)$/i.test(String(type || '').trim());

function usableFacilityEmail(value, domain) {
  const email = typeof value === 'string' ? value.trim().toLowerCase() : '';
  if (!domain || invalidOutreachEmailReason(email) || emailDomain(email) !== domain ||
      isPersonalEmailProviderDomain(domain) || isContaminatedEmailDomain(domain) ||
      isGenericEmail(email)) return false;
  const mailbox = email.split('@')[0].split('+')[0].replace(/\d+$/, '');
  const local = mailbox.replace(/[._-]/g,'');
  // Mailbox text can rule out a shared address but never establish a role.
  return !!local && !sharedMailboxes.has(local) && !rankFacilityTitle(mailbox,null);
}

// Counts are per returned row. Rank only usable addresses, once per mailbox.
// No address, name, title, provider URL or raw response enters the counters.
function resolveFacilityBuyerContacts(emails, {domain, vertical}) {
  const stats = {zeroContacts:emails.length === 0, contactsReturned:emails.length,
    usableEmails:0, withTitles:0, roleMatches:0, roleExclusions:0, duplicates:0,
    selectedRole:null};
  const candidates = new Map();
  const segment = normalizeVertical(vertical);
  // A duplicate row cannot override a shared-mailbox flag.
  const address = row => typeof row?.value === 'string' ? row.value.trim().toLowerCase() : '';
  const shared = new Set(emails.filter(row=>sharedType(row?.type)).map(address));
  for (const row of emails) {
    const title = typeof row?.position === 'string' ? row.position.trim() : '';
    if (title) stats.withTitles++;
    const role = rankFacilityTitle(title, segment);
    if (role) stats.roleMatches++;
    else stats.roleExclusions++;
    const email = address(row);
    if (shared.has(email) || !usableFacilityEmail(email, domain)) continue;
    stats.usableEmails++;
    if (candidates.has(email)) stats.duplicates++;
    const prior = candidates.get(email);
    if (!prior || (role && (!prior.role || role.rank < prior.role.rank))) candidates.set(email,{row,role});
  }
  const [match] = [...candidates.values()].filter(x=>x.role).sort((a,b)=>a.role.rank-b.role.rank);
  if (!match) return {selected:null,stats};
  stats.selectedRole = match.role.category;
  const selected = hunterRowToContact(match.row);
  selected.email = address(match.row);
  // Keep a plain public source reference for CRM provenance only.
  const uri = match.row.sources?.[0]?.uri;
  if (typeof uri === 'string' && URL.canParse(uri)) {
    const url = new URL(uri);
    if (['http:', 'https:'].includes(url.protocol) && !url.username && !url.password && !url.search && !url.hash) {
      selected.sourceUrl = url.href;
    }
  }
  return {selected,stats};
}

module.exports = {
  resolveFacilityBuyerContacts,
  usableFacilityEmail,
  rankContactAgainstRoleTerms,
  selectBestContactForRoleTerms,
  selectHunterDomainSearchMatch,
  usesOwnerIntentFallback,
};