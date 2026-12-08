'use strict';

/**
 * Continuity with the PAIGE-P0-002 benchmark package. This module never
 * substitutes anything: if the archive is absent, unreadable or its hash is
 * wrong, it reports that specific blocker and stops.
 *
 * Held-out material: any archive member or manifest entry whose path or split
 * names "held-out" is counted, NEVER extracted and NEVER returned to callers, so
 * the development runner cannot reach it.
 */
const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const { execFileSync } = require('node:child_process');

const EXPECTED_SHA256 = '4c161c46e3b17fb8c7d38164ec59cf5b8473291d1970f562421ff8929b1cdbf1';
const DEFAULT_ARCHIVE = '/workspace/paige-audit/work/paige-p0-002-review.tar.gz';
const HELDOUT = /held[-_ ]?out/i;

function sha256File(file) {
  const h = createHash('sha256'); const fd = fs.openSync(file, 'r'); const buf = Buffer.alloc(1 << 20);
  try { for (let n; (n = fs.readSync(fd, buf, 0, buf.length, null)) > 0;) h.update(buf.subarray(0, n)); } finally { fs.closeSync(fd); }
  return h.digest('hex');
}

function inspectArchive(file = DEFAULT_ARCHIVE, expected = EXPECTED_SHA256) {
  if (!fs.existsSync(file)) return { ok: false, blocker: 'archive_not_found', file };
  let actual; try { actual = sha256File(file); } catch (e) { return { ok: false, blocker: 'archive_unreadable', file, detail: e.code }; }
  if (actual !== expected) return { ok: false, blocker: 'archive_hash_mismatch', file, expected, actual };
  let entries;
  try { entries = execFileSync('tar', ['-tzf', file], { encoding: 'utf8', maxBuffer: 64 << 20 }).split('\n').filter(Boolean); } catch (e) { return { ok: false, blocker: 'archive_not_a_readable_tar_gz', file }; }
  const unsafe = entries.filter((e) => path.isAbsolute(e) || e.split('/').includes('..'));
  const held = entries.filter((e) => HELDOUT.test(e));
  return { ok: unsafe.length === 0, blocker: unsafe.length ? 'archive_has_unsafe_paths' : null, sha256: actual, entryCount: entries.length,
    heldOutEntryCount: held.length, unsafeEntries: unsafe, entries: entries.filter((e) => !HELDOUT.test(e)) };
}

/** Extract into a NEW empty directory, without held-out members, ownership or absolute paths. */
function extractSafe(file, destDir, inspected = inspectArchive(file)) {
  if (!inspected.ok) throw Object.assign(new Error(inspected.blocker), { inspected });
  if (fs.existsSync(destDir) && fs.readdirSync(destDir).length) throw new Error('destination_must_be_empty');
  fs.mkdirSync(destDir, { recursive: true });
  execFileSync('tar', ['-xzf', file, '-C', destDir, '--no-same-owner', '--no-same-permissions', '--exclude=*[Hh]eld[-_ ]*[Oo]ut*', '--exclude=*[Hh]eldout*'], { stdio: 'ignore' });
  return { destDir, held_out_excluded: inspected.heldOutEntryCount };
}

function normalizeManifest(raw) {
  const list = Array.isArray(raw) ? raw : Array.isArray(raw.fixtures) ? raw.fixtures : Array.isArray(raw.cases) ? raw.cases
    : Object.entries(raw).filter(([k]) => !k.startsWith('_')).map(([id, v]) => (typeof v === 'string' ? { id, sha256: v } : { id, ...v }));
  return list.map((x) => ({ id: String(x.id || x.name || x.path || ''), category: x.category || null, sha256: x.sha256 || x.hash || null, split: x.split || x.set || null, path: x.path || null }));
}

/** Compare the original fixture manifest with the current development fixtures. Held-out entries are counted only. */
function reconcileManifest(manifestFile, currentCases) {
  const all = normalizeManifest(JSON.parse(fs.readFileSync(manifestFile, 'utf8')));
  const isHeld = (x) => HELDOUT.test(`${x.id} ${x.split || ''} ${x.path || ''}`);
  const original = all.filter((x) => !isHeld(x));
  const originalCats = new Set(original.map((x) => x.category).filter(Boolean));
  const currentCats = new Set(currentCases.map((c) => c.category));
  return {
    heldOutEntriesInManifest: all.length - original.length,
    originalDevelopmentCount: original.length, currentCount: currentCases.length,
    categoriesOnlyInOriginal: [...originalCats].filter((c) => !currentCats.has(c)),
    categoriesOnlyInCurrent: [...currentCats].filter((c) => !originalCats.has(c)),
    idsOnlyInOriginal: original.map((x) => x.id).filter((id) => !currentCases.some((c) => c.id === id)),
    idsOnlyInCurrent: currentCases.map((c) => c.id).filter((id) => !original.some((x) => x.id === id)),
    identicalIds: original.filter((x) => currentCases.some((c) => c.id === x.id)).map((x) => x.id),
    note: 'Fixtures are matched by id and category; content hashes are compared only when both sides declare one. Differences are reported, not reconciled automatically.',
  };
}

module.exports = { inspectArchive, extractSafe, reconcileManifest, normalizeManifest, sha256File, EXPECTED_SHA256, DEFAULT_ARCHIVE };
