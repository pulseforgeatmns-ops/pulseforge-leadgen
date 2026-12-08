'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { investigateSerpHit, preScreenSerpHit } = require('../services/anchorTriggerEventSourceInvestigation');
const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
const { fixtureFetchPage, pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');
const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');

function targeting() {
  const mission = triggerEventSuccessorMission({
    id: 'pred',
    client_id: 10,
    payload: { structuredMission: { geography: { cities: ['Manchester', 'Bedford'] } } },
  });
  return mission.structuredMission.targetingStrategy;
}

test('pre-screen rejects snippet without category signal and generic cleaning only', () => {
  const bad = preScreenSerpHit({
    title: 'Janitorial vendor',
    link: 'https://v.test',
    snippet: 'We provide commercial cleaning for offices.',
  }, { triggerCategory: TRIGGER_CATEGORIES.opening_or_expansion, city: 'Manchester' });
  assert.equal(bad.rejected, true);
  assert.equal(bad.reason, 'generic_business_description');
});

test('a buyer action in a search snippet reaches source investigation', () => {
  for (const [category, snippet] of [
    [TRIGGER_CATEGORIES.opening_or_expansion, 'Granite Distribution opened a new warehouse in Nashua'],
    [TRIGGER_CATEGORIES.active_purchasing_or_renewal, 'Merrimack School District invites bids for custodial services'],
  ]) {
    const out = preScreenSerpHit({ link: 'https://buyer.test/notice', snippet }, { triggerCategory: category });
    assert.equal(out.rejected, false, snippet);
  }
});

test('investigateSerpHit rejects inaccessible source pages', async () => {
  const out = await investigateSerpHit({
    title: 'Plant expansion Manchester',
    link: 'https://missing.test/x',
    snippet: 'new location expansion and ribbon cutting.',
  }, {
    triggerCategory: TRIGGER_CATEGORIES.opening_or_expansion,
    city: 'Manchester',
    fetchPage: fixtureFetchPage([]),
  });
  assert.equal(out.rejected, true);
  assert.match(out.reason, /source_page_inaccessible/);
});

test('all five categories qualify only with retrieved source-page facts', async () => {
  const categories = Object.values(TRIGGER_CATEGORIES);
  const tStrategy = targeting();
  for (const cat of categories) {
    const link = `https://ex.test/${cat}`;
    const fetchPage = fixtureFetchPage([{ link, triggerCategory: cat }]);
    const titleByCat = {
      [TRIGGER_CATEGORIES.opening_or_expansion]: 'Acme new location expansion',
      [TRIGGER_CATEGORIES.regulatory_or_compliance]: 'Medical center sanitation inspection',
      [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: 'Warehouse tenant improvement permit',
      [TRIGGER_CATEGORIES.hiring_shortage]: 'Hospital staffing shortage custodial',
      [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: 'School district custodial RFP',
    };
    const snippetByCat = {
      [TRIGGER_CATEGORIES.opening_or_expansion]: 'new location expansion ribbon cutting',
      [TRIGGER_CATEGORIES.regulatory_or_compliance]: 'sanitation inspection compliance remediation',
      [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: 'renovation permit occupancy build-out',
      [TRIGGER_CATEGORIES.hiring_shortage]: 'staffing shortage unfilled custodial vacancies',
      [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: 'custodial services RFP solicitation open for bids',
    };
    const outcome = await investigateSerpHit({
      title: titleByCat[cat],
      link,
      snippet: snippetByCat[cat],
    }, { triggerCategory: cat, city: 'Manchester', fetchPage });
    assert.equal(outcome.rejected, false, `${cat}: ${outcome.reason}`);
    const q = qualifyTriggerEventCandidate(outcome.candidate, {
      targeting: tStrategy,
      missionCities: tStrategy.geography.cities,
    });
    assert.equal(q.qualified, true, `${cat}: ${q.reason}`);
    assert.equal(q.evidence.sourceInvestigation.evidenceAuthority, 'source_page_excerpt');
    assert.ok(q.evidence.observedFacts.length >= 1);
    assert.equal(q.evidence.organizationName.length > 0, true);
    assert.equal(q.evidence.evidenceUrl, link);
  }
});

test('stale and ambiguous dates reject qualification', async () => {
  const link = 'https://ex.test/stale';
  const stalePage = `<p>Acme Manufacturing opened a new warehouse in Manchester, NH on 2018-01-01.</p><p>Archived regional business journal coverage for Greater Manchester NH manufacturing expansion history records.</p>`;
  const out = await investigateSerpHit({
    title: 'Old expansion',
    link,
    snippet: 'new location expansion',
  }, {
    triggerCategory: TRIGGER_CATEGORIES.opening_or_expansion,
    city: 'Manchester',
    fetchPage: fixtureFetchPage([{ link, pageHtml: stalePage }]),
  });
  assert.equal(out.rejected, true);
  assert.equal(out.reason, 'event_evidence_incomplete');
  const ambLink = 'https://ex.test/ambig';
  const ambPage = '<p>Acme Manufacturing opened a new warehouse in Manchester, NH on 2026-01-01 and also 2026-02-01.</p><p>Regional business journal coverage for Greater Manchester NH facility operators and warehouse expansion planning.</p>';
  const amb = await investigateSerpHit({
    title: 'Expansion',
    link: ambLink,
    snippet: 'new location expansion',
  }, {
    triggerCategory: TRIGGER_CATEGORIES.opening_or_expansion,
    city: 'Manchester',
    fetchPage: fixtureFetchPage([{ link: ambLink, pageHtml: ambPage }]),
  });
  assert.equal(amb.rejected, true);
  assert.equal(amb.reason, 'event_evidence_incomplete');
});

test('snippet-only path does not produce verified page authority', async () => {
  const mission = targeting();
  const candidate = {
    name: 'Snippet Co',
    organizationKey: 'snippet-co',
    location: 'Manchester, NH',
    vertical: 'manufacturer',
    primaryTriggerCategory: TRIGGER_CATEGORIES.opening_or_expansion,
    triggerEvidence: {
      organizationName: 'Snippet Co',
      evidenceUrl: 'https://x.test',
      evidenceSummary: 'snippet says expansion',
      discoveryChannel: 'trigger_event_public_web',
      observedFacts: [],
      sourceInvestigation: { status: 'retrieved', evidenceAuthority: 'search_snippet' },
    },
  };
  const q = qualifyTriggerEventCandidate(candidate, { targeting: mission, missionCities: mission.geography.cities });
  assert.equal(q.qualified, false);
  assert.equal(q.reason, 'snippet_only_evidence_not_verified');
});

test('generic job posting without shortage language rejects', async () => {
  const link = 'https://jobs.test/careers';
  const pageHtml = `<html><body><p>Job posting on the careers page: now hiring custodial roles published 2026-06-15.</p>
  <p>Facility operators documented this careers update for the Greater Manchester NH regional hospitals network.</p></body></html>`;
  const out = await investigateSerpHit({
    title: 'Hospital careers',
    link,
    snippet: 'staffing shortage unfilled custodial roles',
  }, {
    triggerCategory: TRIGGER_CATEGORIES.hiring_shortage,
    city: 'Manchester',
    fetchPage: fixtureFetchPage([{ link, pageHtml }]),
  });
  assert.equal(out.rejected, true);
  assert.match(out.reason, /event_evidence_incomplete/);
});
test('a local office reference cannot relocate an expansion event', () => {
  const { observeTriggerEvent } = require('../services/anchorTriggerEventObservation');
  const category = TRIGGER_CATEGORIES.opening_or_expansion;
  const now = new Date('2026-12-07T12:00:00Z');
  const remoteEvent = 'Core Scientific opened a new data center in Auburn, Alabama with a back office in Nashua, NH on November 18, 2026.';
  assert.equal(observeTriggerEvent(remoteEvent, category, { now }), null);

  const localEvent = 'Granite Distribution opened a new warehouse in Auburn, New Hampshire on November 18, 2026.';
  const observation = observeTriggerEvent(localEvent, category, { now });
  assert.equal(observation?.facilityLocation, 'Auburn, NH');
  assert.equal(observation?.eventDate, '2026-11-18');
});
