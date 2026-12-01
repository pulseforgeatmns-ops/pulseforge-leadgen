'use strict';

/**
 * MAX-P0-006 -- platform-neutral deployed-revision resolution for revision-pinned grants.
 *
 * The pinned revision used to be read from one platform variable (RAILWAY_GIT_COMMIT_SHA), which is absent on Render. This resolves the
 * deployed revision from every known platform identifier and FAILS CLOSED:
 *   - no identifier set                         -> revision_unavailable
 *   - any set identifier is not a full SHA      -> revision_invalid   (a short or mixed-case value is never normalised or prefix-matched)
 *   - two set identifiers disagree              -> revision_conflict
 * Only a single agreed 40-hex lowercase commit is ever returned. Reads `env` at call time; never throws; exposes no secrets.
 */
const FULL_SHA = /^[a-f0-9]{40}$/;
const SOURCES = Object.freeze(['RENDER_GIT_COMMIT', 'RAILWAY_GIT_COMMIT_SHA']);

/** @returns {{ ok: true, revision: string, sources: string[] } | { ok: false, reason: string, revision: null }} */
function resolveDeployedRevision(env = process.env) {
  const set = SOURCES.filter((name) => env[name] !== undefined && env[name] !== null && env[name] !== '').map((name) => [name, env[name]]);
  if (!set.length) return { ok: false, reason: 'revision_unavailable', revision: null };
  if (set.some(([, value]) => typeof value !== 'string' || !FULL_SHA.test(value))) return { ok: false, reason: 'revision_invalid', revision: null };
  if (new Set(set.map(([, value]) => value)).size !== 1) return { ok: false, reason: 'revision_conflict', revision: null };
  return { ok: true, revision: set[0][1], sources: set.map(([name]) => name) };
}

module.exports = { FULL_SHA, SOURCES, resolveDeployedRevision };
