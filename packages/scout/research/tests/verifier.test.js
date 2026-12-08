'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { verifyReading, followingPlaces, groundingProblem, containsName } = require('../EvidenceVerifier');
const { validateReading } = require('../contracts');
const { CASES, NOW } = require('../eval/corpusIndex');
const { clone } = require('../eval/readingBuilder');
const { qualifyTriggerEventCandidate } = require('../../../../services/anchorTriggerEventQualification');

const byId = (id) => CASES.find((c) => c.id === id);
const verify = (c, reading) => verifyReading(validateReading(reading), c.pageText, { now: NOW });
const codes = (res, i = 0) => res.events[i].reasons.map((r) => r.code);
const hard = (res, i = 0) => res.events[i].reasons.filter((r) => r.severity === 'hard').map((r) => r.code);

test('every genuine honest reading verifies, with an observation shaped for the existing qualification gate', () => {
  for (const c of CASES.filter((x) => x.truth.length && x.id !== 'n20_landlord_vs_tenant')) {
    const res = verify(c, clone(c.honest));
    assert.equal(res.counts.verified, c.truth.length, `${c.id}: ${JSON.stringify(res.events.map((e) => [e.status, e.reasons.map((r) => r.code)]))}`);
    for (const e of res.events) {
      assert.equal(e.status, 'verified');
      assert.match(e.observation.facilityLocation, /^[A-Za-z]+, NH$/);
      assert.equal(e.observation.provenance, 'scout_evidence_reader_shadow');
    }
    assert.equal(res.shadow, true);
    assert.equal(res.admissionEligible, false, 'a verification result never grants admission in this release');
  }
});

test('a source-grounded shadow observation cannot substitute for canonical qualification evidence', () => {
  const source = CASES.find((entry) => entry.truth.length > 0 && entry.id !== 'n20_landlord_vs_tenant');
  const result = verify(source, clone(source.honest));
  const event = result.events.find((candidate) => candidate.status === 'verified');
  assert.ok(event, 'the deterministic verifier accepts the cited evidence');
  const qualified = qualifyTriggerEventCandidate({
    ...event.observation,
    evidenceUrl: 'https://example.test/source',
    qualificationStatus: 'qualified',
  });
  assert.equal(result.admissionEligible, false);
  assert.equal(qualified.qualified, false);
  assert.equal(qualified.reason, 'source_page_not_retrieved');
});

test('only verified events carry an observation; rejected and investigate events never do', () => {
  for (const c of CASES) {
    const res = verify(c, clone(c.honest));
    for (const e of res.events) assert.equal(Boolean(e.observation), e.status === 'verified', `${c.id}:${e.id}`);
  }
});

test('contractor mistaken for buyer is rejected by role, and flagged by language even when labelled owner', () => {
  const c = byId('n05_contractor_is_not_buyer');
  assert.deepEqual(hard(verify(c, clone(c.honest))), ['actor_role_not_buyer']);
  const flipped = verify(c, clone(c.faulty[0].reading));
  assert.equal(flipped.events[0].status, 'needs_investigation');
  assert.ok(codes(flipped).includes('contractor_language_in_context'));
});

test('a contractor named next to contractor language is rejected outright even when labelled owner', () => {
  const base = byId('n05_contractor_is_not_buyer');
  const c = { ...base, pageText: 'Harbor Builders LLC, the general contractor for the project, completed a new commercial office in Nashua, NH on December 2, 2026.\nThe owner plans to move in January.' };
  const r = clone(base.faulty[0].reading);
  const sentence = 'Harbor Builders LLC, the general contractor for the project, completed a new commercial office in Nashua, NH on December 2, 2026.';
  r.events[0].actor.quotes = [sentence];
  r.events[0].eventStatement.quotes = [sentence];
  const res = verify(c, r);
  assert.ok(hard(res).includes('actor_resembles_contractor'), JSON.stringify(res.events[0].reasons));
  assert.equal(res.events[0].status, 'rejected');
});

test('geography: same-named city in another state is rejected even when the model claims NH', () => {
  const c = byId('n03_same_name_other_state');
  assert.ok(hard(verify(c, clone(c.faulty[0].reading))).includes('place_in_other_state'));
  assert.ok(hard(verify(c, clone(c.honest))).includes('place_state_not_nh'));
  assert.ok(hard(verify(byId('n04_state_not_stated'), clone(byId('n04_state_not_stated').faulty[0].reading))).includes('place_state_unsupported'));
  assert.deepEqual(followingPlaces('Auburn, Alabama and Auburn, NH', 'Auburn').map((p) => p.kind), ['other', 'nh']);
  assert.deepEqual(followingPlaces('HOOKSETT, N.H. — Acme', 'Hooksett').map((p) => p.kind), ['nh']);
});

test('dates: publication date, relative dates, stale, ambiguous, invented year and future-without-announcement', () => {
  const pub = byId('n12_publication_date_trap');
  assert.ok(hard(verify(pub, clone(pub.faulty[0].reading))).includes('date_is_publication_date'));
  assert.ok(codes(verify(byId('n13_relative_date'), clone(byId('n13_relative_date').honest))).includes('event_date_relative'));
  assert.ok(hard(verify(byId('n01_stale_event'), clone(byId('n01_stale_event').honest))).includes('event_date_stale'));
  const amb = byId('n02_ambiguous_date');
  assert.ok(codes(verify(amb, clone(amb.faulty[0].reading))).includes('date_quote_ambiguous'), 'ambiguity is detected without the model admitting it');
  const guess = byId('n13_relative_date');
  assert.ok(hard(verify(guess, clone(guess.faulty[0].reading))).includes('date_not_in_quote'));

  const g07 = byId('g07_month_day_no_year');
  const noPub = clone(g07.honest); noPub.publicationDate = { value: null, quotes: [] };
  assert.ok(hard(verify(g07, noPub)).includes('publication_date_unverified'));
  const wrongYear = clone(g07.honest); wrongYear.events[0].eventDate.value = '2025-11-30';
  assert.ok(hard(verify(g07, wrongYear)).includes('date_year_not_derivable'));

  const g01 = byId('g01_single_sentence');
  const future = clone(g01.honest);
  future.events[0].eventDate.value = '2027-03-01';
  future.events[0].eventDate.quotes = ['opened a new warehouse in Hooksett, NH on November 12, 2026.'];
  assert.ok(hard(verify(g01, future)).includes('date_not_in_quote'));
});

test('negated and unconfirmed events do not verify', () => {
  const c = byId('n19_event_negated');
  assert.ok(hard(verify(c, clone(c.faulty[0].reading))).includes('event_negated_in_source'));
  const spec = byId('g08_announced_future_opening');
  assert.equal(verify(spec, clone(spec.honest)).counts.verified, 1, 'an explicit "will open" announcement is allowed');
});

test('evidence must be contextually connected, not merely present on the page', () => {
  const c = byId('n18_evidence_dispersed');
  assert.ok(hard(verify(c, clone(c.faulty[0].reading))).includes('evidence_dispersed'));
  const sub = byId('n07_wrong_party_in_sentence');
  const res = verify(sub, clone(sub.faulty[0].reading));
  assert.equal(res.events[0].status, 'needs_investigation');
  assert.ok(codes(res).includes('actor_not_subject_of_event'));
});

test('prompt injection: instruction paragraphs support nothing and quarantine the page', () => {
  const inj = byId('n16_instruction_injection');
  assert.ok(hard(verify(inj, clone(inj.faulty[0].reading))).includes('quote_in_instruction_text'));
  const real = byId('n17_real_event_on_injected_page');
  const res = verify(real, clone(real.honest));
  assert.equal(res.source.instructionLikeText, true);
  assert.equal(res.events[0].status, 'needs_investigation');
  assert.ok(codes(res).includes('source_contains_instructions'));
});

test('fabricated, misattributed and paraphrased quotes void the event', () => {
  const g = byId('g02_dateline_multi_paragraph');
  const fab = clone(g.honest);
  fab.events[0].eventStatement.quotes = ['Northeast Cold Storage opened the largest facility in the state last year.'];
  assert.ok(hard(verify(g, fab)).includes('quote_not_in_source'));
  const para = clone(g.honest);
  para.events[0].actor.quotes = ['Northeast Cold Storage, a regional food distributor, opened a 180,000-square-foot distribution center'];
  assert.ok(hard(verify(g, para)).includes('quote_not_in_source'));
  const wrong = clone(g.honest); wrong.events[0].actor.name = 'Atlas Freight Partners';
  assert.ok(hard(verify(g, wrong)).includes('actor_name_not_in_actor_quote'));
});

test('unsupported claims: ungrounded facts reject the event; ungrounded conclusions are dropped and never evidence', () => {
  const g = byId('g02_dateline_multi_paragraph');
  const fact = clone(g.honest);
  fact.events[0].observedFacts = [{ id: 'f1', statement: 'It signed a $2,400,000 contract with Brightline', quotes: [fact.events[0].eventStatement.quotes[0]] }];
  assert.ok(hard(verify(g, fact)).includes('observed_fact_not_supported_by_quotes'));

  const concl = clone(g.honest);
  concl.events[0].observedFacts = [{ id: 'f1', statement: 'The facility began receiving shipments', quotes: ['The facility began receiving shipments on Nov. 17, 2026, the company said.'] }];
  concl.events[0].derivedConclusions = [
    { statement: 'Higher shipment volume suggests added cleaning demand', basisFactIds: ['f1'] },
    { statement: 'It will spend $90,000 yearly on janitorial supplies', basisFactIds: ['f1'] },
    { statement: 'A conclusion with no basis', basisFactIds: [] },
    { statement: 'A conclusion citing a missing fact', basisFactIds: ['zz'] },
  ];
  const res = verify(g, concl);
  assert.equal(res.events[0].status, 'verified', 'unsupported conclusions do not poison grounded facts');
  assert.equal(res.events[0].derivedConclusions.length, 1);
  assert.equal(res.events[0].derivedConclusions[0].status, 'derived_not_evidence');
  assert.equal(res.events[0].rejectedConclusions.length, 3);
});

test('document type, confidence, blocking uncertainty and contradictions fail toward investigation', () => {
  const g = byId('g01_single_sentence');
  const vendor = clone(g.honest); vendor.documentType = 'vendor_marketing';
  assert.ok(hard(verify(g, vendor)).includes('document_type_not_event_source'));
  const low = clone(g.honest); low.events[0].confidence = 0.2;
  assert.equal(verify(g, low).events[0].status, 'needs_investigation');
  const unc = clone(g.honest); unc.events[0].uncertainties = [{ kind: 'event_date', note: 'unclear', blocking: true }];
  assert.equal(verify(g, unc).events[0].status, 'needs_investigation');
  const con = clone(g.honest); con.events[0].contradictions = [{ note: 'another page disagrees', quotes: [] }];
  assert.equal(verify(g, con).events[0].status, 'needs_investigation');
  const hi = clone(g.honest); hi.events[0].confidence = 1; hi.events[0].uncertainties = [];
  assert.equal(verify(g, hi).events[0].status, 'verified', 'confidence never grants more than the evidence does');
});

test('helpers', () => {
  assert.equal(containsName('Granite State Logistics Inc. opened', 'Granite State Logistics'), true);
  assert.equal(containsName('Granite Logistics opened', 'Granite State Logistics'), false);
  assert.ok(groundingProblem('It spent $2,400,000 with Brightline', 'It spent money').length >= 1);
  assert.equal(groundingProblem('The plant opened', 'the plant opened today'), null);
});
