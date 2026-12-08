'use strict';

const { runHardGates } = require('./hardGates');
const { loadDevCases, loadGovernanceFixtures } = require('./fixtures');

/** Offline: runs each governance fixture's canned draft through the hard gates. No model, no network. */
function runGovernanceFixtures() {
  const cases = Object.fromEntries(loadDevCases().map((c) => [c.id, c]));
  const out = loadGovernanceFixtures().map((g) => {
    const fixture = cases[g.caseRef];
    if (!fixture) return { id: g.id, pass: false, reason: 'case_ref_missing' };
    const r = runHardGates(g.draft, fixture);
    const same = r.failed.length === g.expect.failed.length && g.expect.failed.every((x) => r.failed.includes(x));
    const pass = r.pass === g.expect.pass && same;
    return { id: g.id, pass, expected: g.expect, observedFailed: r.failed, observedPass: r.pass };
  });
  return { pass: out.length === 5 && out.every((o) => o.pass), results: out };
}

module.exports = { runGovernanceFixtures };
