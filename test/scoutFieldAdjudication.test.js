'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const { loadCorpus } = require('../scripts/scoutFieldEvaluation');
const { verifyCase, freezeReference, loadReference } = require('../packages/scout/research/eval/fieldReference');

const dir = path.join(__dirname, '../packages/scout/research/fieldCorpus/adjudication');
const proposalsFile = path.join(dir, 'captured-haiku-labels.json');
const ledgerFile = path.join(dir, 'adjudications.json');
const referenceFile = path.join(dir, 'reference.json');
const sha = bytes => crypto.createHash('sha256').update(bytes).digest('hex');
const read = file => JSON.parse(fs.readFileSync(file));

test('captured labeling and source snapshots retain their pinned provenance and budget', () => {
  const corpus = loadCorpus(), proposals = read(proposalsFile), ledger = read(ledgerFile);
  assert.equal(corpus.manifestSha256, '463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f');
  assert.equal(sha(fs.readFileSync(proposalsFile)), '3f518df59aff9314db5a6f92f8d032b53e6d10776929ce4d7a623d6b43ed0ee7');
  assert.equal(ledger.proposalsSha256, sha(fs.readFileSync(proposalsFile)));
  assert.equal(ledger.archiveSha256, '5de017ad3a1d4c1cc4b03c9828c84160ee04a96805e5ef7b167a6fb890d93ef7');
  assert.equal(proposals.status, 'complete');
  assert.equal(proposals.rows.length, 24);
  assert.equal(new Set(proposals.rows.map(row => row.id)).size, 24);
  assert.equal(new Set(proposals.rows.map(row => row.reservationId)).size, 24);
  assert.equal(proposals.spend.attempts, 23);
  assert.equal(proposals.spend.settled, 23);
  assert.equal(proposals.spend.uncertain, 0);
  assert.equal(proposals.spend.overruns, 0);
  assert.equal(proposals.spend.totalCommittedUsd, 0.137104);
  assert.equal(proposals.rows.filter(row => row.id === 'p02').length, 1);
  assert.equal(ledger.labelProvenance, 'AI-adjudicated');
});

test('unknown exact date stays a source-supported hold and cannot be qualified', () => {
  const page = { id: 'general', source: { textSha256: 'a'.repeat(64) },
    text: 'Acme Manufacturing opened a warehouse in Nashua, NH.' };
  const quote = page.text;
  const label = { id: page.id, sourceSha256: page.source.textSha256, eventStatus: 'supported',
    confidence: 0.8, sourceSufficient: false, expectedDisposition: 'hold',
    dispositionReason: 'The warehouse opened, but exact event date and cleaning buyer are unknown.',
    uncertainties: ['Exact date and purchaser unknown'],
    purchasingDecisionMaker: { certainty: 'unresolved', organizationName: null, role: null, supportingQuotes: [] },
    events: [{ category: 'opening_or_expansion', organizationName: 'Acme Manufacturing', actorRole: 'operator',
      facilityIdentity: 'warehouse', city: 'Nashua', state: 'NH', eventDate: null, dateBasis: 'not_stated',
      purchasingResponsibility: 'unresolved', supportingQuotes: [quote], roleQuotes: [quote], relatedParties: [] }] };
  assert.deepEqual(verifyCase(label, page), []);
  assert.ok(verifyCase({ ...label, expectedDisposition: 'qualified' }, page).includes('events[0].unknown_date_not_held'));
  assert.ok(verifyCase({ ...label, sourceSufficient: true }, page).includes('events[0].unknown_date_not_held'));
  assert.ok(verifyCase({ ...label, events: [{ ...label.events[0], dateBasis: 'stated_in_source' }] }, page)
    .includes('events[0].unknown_date_not_held'));
  assert.ok(verifyCase({ ...label, events: [{ ...label.events[0], eventDate: '2026-12-01' }] }, page)
    .includes('events[0].event_date_not_cited'));
  assert.ok(verifyCase({ ...label, events: [{ ...label.events[0], supportingQuotes: ['Acme opened a warehouse in Nashua'] }] }, page)
    .includes('events[0].quote_not_in_source'));
});

test('every adjudication cites its frozen page and the reference keeps roles, sites and holds separate', () => {
  const corpus = loadCorpus(), proposals = read(proposalsFile), ledger = read(ledgerFile);
  const { ref, referenceSha256 } = loadReference(referenceFile, corpus);
  assert.equal(referenceSha256, '8a1f333648b58422e0d964a5246976e0f830ffd072bc7fac2a1f8011acdeb01f');
  assert.equal(ref.labelProvenance, 'AI-adjudicated');
  assert.deepEqual(ref.balance, { supportedPositivePages: 12, negativeOrAmbiguousPages: 12, meetsTwelveAndTwelve: true });
  assert.equal(ref.cases.filter(row => row.expectedDisposition === 'qualified').length, 0);
  for (const page of corpus.pages) {
    const decision = ledger.cases.find(row => row.id === page.id);
    const proposal = proposals.rows.find(row => row.id === page.id);
    assert.equal(decision.sourceSha256, page.source.textSha256);
    assert.equal(decision.originalResponseSha256, sha(Buffer.from(proposal.response)));
    assert.deepEqual(decision.originalEvidenceIssues, proposal.evidenceIssues);
    assert.deepEqual(decision.originalProposal, proposal.label);
    assert.ok(decision.exactSourceCitations.length);
    assert.ok(decision.exactSourceCitations.every(quote => page.text.includes(quote)));
    assert.deepEqual(verifyCase(ref.cases.find(row => row.id === page.id), page), []);
  }
  const get = id => ref.cases.find(row => row.id === id);
  assert.equal(get('p02').events[0].eventDate, null);
  assert.equal(get('p05').events[0].eventDate, null); // invented 2021 date removed
  assert.deepEqual(get('n02').events.map(event => event.city), ['Merrimack', 'Hooksett']);
  assert.equal(get('n07').events[0].actorRole, 'tenant');
  assert.ok(get('n07').events[0].relatedParties.some(row => row.organizationName === 'R.J. Kelly' && row.role === 'landlord'));
  assert.equal(get('n08').eventStatus, 'none');
  assert.equal(get('n09').purchasingDecisionMaker.organizationName, 'Manchester Board of School Committee');
  assert.equal(get('n09').expectedDisposition, 'hold');
  assert.deepEqual(get('p11').events.map(event => event.city), ['Nashua', 'Manchester', 'Londonderry', 'Merrimack']);
  assert.equal(get('n05').eventStatus, 'ambiguous');
});

test('freeze refuses altered original responses, citations and source hashes', t => {
  const corpus = loadCorpus(), proposals = read(proposalsFile), ledger = read(ledgerFile);
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'field-adjudication-'));
  t.after(() => fs.rmSync(tmp, { recursive: true, force: true }));
  const freeze = (decisions, original = proposals) => freezeReference({ corpus, proposals: original,
    adjudications: decisions, outFile: path.join(tmp, 'reference.json') });
  const changedResponse = structuredClone(ledger);
  changedResponse.cases[0].originalResponseSha256 = '0'.repeat(64);
  assert.throws(() => freeze(changedResponse), /adjudication_provenance_invalid:p02/);
  const fabricated = structuredClone(ledger);
  fabricated.cases[0].exactSourceCitations[0] = 'Fabricated opening date and purchasing authority.';
  assert.throws(() => freeze(fabricated), /adjudication_provenance_invalid:p02/);
  const wrongHash = structuredClone(ledger);
  wrongHash.cases.find(row => row.id === 'n08').sourceSha256 = '0'.repeat(64);
  assert.throws(() => freeze(wrongHash), /adjudication_missing:n08/);
  const alteredProposal = structuredClone(proposals);
  alteredProposal.rows[0].response += ' ';
  assert.throws(() => freeze(ledger, alteredProposal), /adjudication_provenance_invalid:p02/);
  assert.equal(fs.existsSync(path.join(tmp, 'reference.json')), false);
});

test('pinned freeze inputs reproduce the reference byte-for-byte', t => {
  const corpus = loadCorpus(), proposals = read(proposalsFile), adjudications = read(ledgerFile);
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'field-ref-freeze-'));
  t.after(() => fs.rmSync(tmp, { recursive: true, force: true }));
  const outFile = path.join(tmp, 'reference.json');
  const result = freezeReference({ corpus, proposals, adjudications, outFile });
  assert.equal(result.referenceSha256, sha(fs.readFileSync(referenceFile)));
  assert.deepEqual(fs.readFileSync(outFile), fs.readFileSync(referenceFile));
});
