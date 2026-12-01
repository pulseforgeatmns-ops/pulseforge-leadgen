'use strict';
/** MAX-P0-005 Package D-B structural pins (no database): verifier modules are read-only and inert, the registry is closed and default-deny. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const DIR = path.join(__dirname, '..', 'services', 'maxReliability', 'outcomeVerifiers');
const strip = (src) => src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');
const files = fs.readdirSync(DIR).filter((f) => f.endsWith('.js'));

test('DBS-1 verifier modules perform no write, lock, DDL, network, model, provider or outbound access', () => {
  assert.ok(files.length >= 8);
  for (const f of files) {
    const src = strip(fs.readFileSync(path.join(DIR, f), 'utf8'));
    const sqlOnly = f === 'reads.js';
    assert.ok(!/\b(INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|TRUNCATE|DROP\s|ALTER\s|CREATE\s+(TABLE|INDEX|FUNCTION)|pg_advisory|FOR\s+UPDATE|LOCK\s+TABLE)\b/i.test(src), `${f}: no write/DDL/lock`);
    assert.ok(!/require\(['"][^'"]*(db|dbClient|pg|http|https|net|dns|child_process|anthropic|meteredGemini|guardedDispatch|externalActionLedger|outbound|emmett|dispatch)[^'"]*['"]\)/i.test(src), `${f}: no pool, network, model, ledger or dispatcher import`);
    assert.ok(!/\b(fetch\(|process\.env\.(ANTHROPIC|GEMINI)|\.query\(|new Pool|\.connect\()/.test(src), `${f}: no direct database or network access`);
    if (!sqlOnly) assert.ok(!/\bSELECT\b/.test(src), `${f}: SQL lives only in reads.js`);
  }
});

test('DBS-2 the extra reads are a closed set of tenant-bound SELECTs', () => {
  const { READS } = require('../services/maxReliability/outcomeVerifiers/reads');
  assert.deepEqual(Object.keys(READS).sort(), ['client_service_area', 'inbound_observation', 'objective_state', 'provider_claim', 'research_candidates', 'root_window', 'scout_prospects']);
  assert.ok(Object.isFrozen(READS));
  for (const [name, def] of Object.entries(READS)) {
    assert.ok(/^\s*(WITH[\s\S]*?)?SELECT\b/i.test(def.sql), name);
    assert.ok(!/\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|LOCK)\b/i.test(def.sql), name);
    assert.ok(/(tenant_id|client_id::text) = \$1/.test(def.sql), `${name} is tenant-bound`);
    assert.ok(/\$2/.test(def.sql), `${name} binds the root parameter so the statement types`);
  }
});

test('DBS-3 the registry is frozen with no registration API, default-off, allowlisted, and excludes test-only kinds', () => {
  const reg = require('../services/maxReliability/outcomeVerifiers/registry');
  const catalog = require('../services/maxReliability/outcomeVerifiers/catalog');
  assert.deepEqual(Object.keys(reg).sort(), ['COMPOSITE_ID', 'PRODUCTION_ALLOWLIST', 'VERIFIERS', 'enabled', 'resolvePredicateRequirement', 'resolveVerdictSource']);
  assert.ok(Object.isFrozen(reg.VERIFIERS) && Object.isFrozen(reg.PRODUCTION_ALLOWLIST) && Object.isFrozen(catalog.PRODUCTION) && Object.isFrozen(catalog.TEST_ONLY));
  assert.equal(reg.resolveVerdictSource(reg.COMPOSITE_ID, {}), null, 'default off');
  const on = { MAX_OBJECTIVE_VERIFIERS: 'true' };
  assert.ok(reg.resolveVerdictSource(reg.COMPOSITE_ID, on));
  assert.deepEqual([...reg.VERIFIERS[reg.COMPOSITE_ID].authority.kinds].sort(), ['discovery_evidence', 'internal_mutation', 'specialist_deliverable']);
  for (const p of Object.keys(catalog.TEST_ONLY)) assert.equal(reg.resolvePredicateRequirement(p, on), null, `${p} is test-only`);
  assert.ok(!Object.keys(catalog.PRODUCTION).some((p) => p in catalog.TEST_ONLY));
});

test('DBS-4 production authority stays default-deny with the flag off, and the objective flags default off', () => {
  const saved = process.env.MAX_OBJECTIVE_VERIFIERS; delete process.env.MAX_OBJECTIVE_VERIFIERS;
  try {
    const a = require('../services/maxReliability/objectiveProgressionAuthority');
    assert.equal(a.resolveVerdictSource('ovr:composite:v1'), null); assert.equal(a.resolvePredicateRequirement('lead_list_ready'), null);
    assert.deepEqual(Object.keys(a.REGISTRY), []);
  } finally { if (saved !== undefined) process.env.MAX_OBJECTIVE_VERIFIERS = saved; }
});
