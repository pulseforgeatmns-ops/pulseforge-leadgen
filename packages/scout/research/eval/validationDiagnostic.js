'use strict';

const { VERDICTS, DOCUMENT_TYPES, READER_CATEGORIES, ACTOR_ROLES, FACILITY_KINDS,
  DATE_BASES, UNCERTAINTY_KINDS, MISSING_EVIDENCE_KINDS, FOLLOW_UP_ACTIONS } = require('../contracts');

function allowedFor(field) {
  if (field === 'verdict') return VERDICTS;
  if (field === 'documentType') return DOCUMENT_TYPES;
  if (/^events\[\d+\]\.category$/.test(field)) return READER_CATEGORIES;
  if (/^events\[\d+\]\.actor\.role$/.test(field)) return ACTOR_ROLES;
  if (/^events\[\d+\]\.facility\.kind$/.test(field)) return FACILITY_KINDS;
  if (/^events\[\d+\]\.eventDate\.basis$/.test(field)) return DATE_BASES;
  if (/^events\[\d+\]\.uncertainties\[\d+\]\.kind$/.test(field)) return UNCERTAINTY_KINDS;
  if (/^events\[\d+\]\.missingEvidence\[\d+\]$/.test(field)) return MISSING_EVIDENCE_KINDS;
  if (/^events\[\d+\]\.followUp\[\d+\]\.action$/.test(field)) return FOLLOW_UP_ACTIONS;
  return null;
}

function sanitizedValidationDiagnostic(result) {
  if (!result || result.reason !== 'reading_contract:reading_bad_enum' || typeof result.detail !== 'string') return null;
  const split = result.detail.indexOf('=');
  if (split < 0) return null;
  const field = result.detail.slice(0, split);
  const allowed = allowedFor(field);
  if (!allowed) return null;
  const value = result.detail.slice(split + 1);
  // The canonical validator already bounds this value to 40 characters. Only
  // simple enum-like text is retained; never save source text or credentials.
  const received = /^[A-Za-z0-9_ -]{1,40}$/.test(value)
    && !/(?:sk-ant|bearer|authorization|api[_ -]?key)/i.test(value) ? value : '[redacted]';
  return { field, received, allowed: [...allowed] };
}

module.exports = { allowedFor, sanitizedValidationDiagnostic };
