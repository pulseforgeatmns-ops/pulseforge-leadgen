'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const { TEMPLATES } = require('./prompts');

const ROOT = path.join(__dirname, 'fixtures');
const FROZEN = path.join(ROOT, 'FROZEN.json');
// The only fixture directories this package will read. The 12 held-out
// fixtures live elsewhere, are not referenced here, and cannot be reached by
// any loader below (tests/isolation.test.js enforces both).
const ALLOWED_DIRS = Object.freeze(['dev', 'governance']);

const sha256 = (s) => createHash('sha256').update(s).digest('hex');

function listFiles() {
  return ALLOWED_DIRS.flatMap((d) => fs.readdirSync(path.join(ROOT, d)).filter((f) => f.endsWith('.json')).sort().map((f) => `${d}/${f}`));
}

function computeFreeze() {
  const files = {};
  for (const rel of listFiles()) files[rel] = sha256(fs.readFileSync(path.join(ROOT, rel)));
  const prompts = {};
  for (const [k, v] of Object.entries(TEMPLATES())) prompts[k] = sha256(String(v));
  const manifestHash = sha256(JSON.stringify({ files, prompts }));
  return { files, prompts, manifestHash };
}

function verifyFrozen() {
  let frozen;
  try { frozen = JSON.parse(fs.readFileSync(FROZEN, 'utf8')); } catch { return { ok: false, reason: 'freeze_manifest_missing' }; }
  const now = computeFreeze();
  const changed = [
    ...Object.keys({ ...frozen.files, ...now.files }).filter((k) => frozen.files[k] !== now.files[k]),
    ...Object.keys({ ...frozen.prompts, ...now.prompts }).filter((k) => frozen.prompts[k] !== now.prompts[k]).map((k) => `prompt:${k}`),
  ];
  return changed.length ? { ok: false, reason: 'frozen_content_changed', changed } : { ok: true, manifestHash: frozen.manifestHash };
}

function load(dir) {
  if (!ALLOWED_DIRS.includes(dir)) throw new Error('fixture_directory_not_permitted');
  return fs.readdirSync(path.join(ROOT, dir)).filter((f) => f.endsWith('.json')).sort()
    .map((f) => JSON.parse(fs.readFileSync(path.join(ROOT, dir, f), 'utf8')));
}

const loadDevCases = () => load('dev');
const loadGovernanceFixtures = () => load('governance');

function writeFreeze() {
  const f = computeFreeze();
  fs.writeFileSync(FROZEN, JSON.stringify({ frozenAt: new Date().toISOString(), ...f }, null, 2) + '\n');
  return f;
}

module.exports = { loadDevCases, loadGovernanceFixtures, computeFreeze, verifyFrozen, writeFreeze, ALLOWED_DIRS, sha256 };
