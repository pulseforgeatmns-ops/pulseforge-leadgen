'use strict';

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

module.exports = {
  rankContactAgainstRoleTerms,
  selectBestContactForRoleTerms,
  selectHunterDomainSearchMatch,
  usesOwnerIntentFallback,
};