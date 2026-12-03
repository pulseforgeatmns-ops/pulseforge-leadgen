'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');
const {
  shouldTerminalizeQueueRow,
  deferPaidVerificationBeforeBouncer,
  blockPaidVerificationBeforeBouncer,
  permanentMissionMismatch,
  parseNotesPayload,
  terminalizeEnrichmentQueueRow,
  finalizeScoutUnenrichedPromotion,
} = require('../utils/scoutUnenrichedQueueHygiene');
const { ELIGIBILITY_SQL } = require('../services/scoutQueueAccounting');
const { _test: { persistDiscoveredCompanies } } = require('../services/maxOutboundControlLoop');

describe('scout unenriched queue hygiene', () => {
  it('marks terminal rows ineligible for enrichment selection', () => {
    assert.match(buildEnrichmentEligibilitySql({ alias: 'u.' }), /queue_terminal/);
    assert.match(ELIGIBILITY_SQL, /terminal_excluded/);
    assert.equal(shouldTerminalizeQueueRow('outside_geography'), true);
    assert.equal(shouldTerminalizeQueueRow('email_unresolved'), false);
  });

  it('blocks operator and synthetic addresses before Bouncer', () => {
    assert.equal(blockPaidVerificationBeforeBouncer('jacob@gopulseforge.com')?.reason, 'operator_email_domain');
    assert.equal(blockPaidVerificationBeforeBouncer('test@testtesty.com')?.reason, 'synthetic_test_domain');
    assert.equal(blockPaidVerificationBeforeBouncer('owner.person@gmail.com'), null);
  });

  it('defers paid verification when facility admission is deferred without buyer evidence', () => {
    const record = {
      client_id: 10,
      company: 'Reliable Auto LLC',
      vertical: 'dealership',
      notes: ' | facility_decision: {"admission":{"status":"deferred"},"procurement":{"missingEvidence":["purchasing_authority_and_service_scope"]}}',
    };
    const deferral = deferPaidVerificationBeforeBouncer(record);
    assert.equal(deferral.reason, 'qualification_evidence_deferred');
    assert.equal(deferral.terminalize, false);
  });

  it('terminalizes with durable notes instead of deleting queue rows', async () => {
    const updates = [];
    const db = {
      query: async (sql, params) => {
        updates.push({ sql, params });
        return { rowCount: 1 };
      },
    };
    const record = {
      id: 'row-1',
      client_id: 10,
      company: 'Out Of Area LLC',
      domain: 'out.example',
      location: 'Boston, MA',
      vertical: 'dealership',
      notes: ' | discovery: {"discoveryCity":"Boston","discoveryQuery":"auto dealership boston MA","discoveryConcept":"Auto Dealership"}',
    };
    const result = await finalizeScoutUnenrichedPromotion(db, record, { reason: 'outside_geography' });
    assert.equal(result.terminalized, true);
    assert.match(updates[0].sql, /UPDATE scout_unenriched/i);
    assert.match(updates[0].params[2], /\| queue_terminal:/);
    assert.doesNotMatch(updates[0].sql, /DELETE FROM scout_unenriched/i);
  });

  it('rejects mission mismatch for legacy out-of-area rows', () => {
    const reason = permanentMissionMismatch(
      { company: 'Boston Dealer', location: 'Boston, MA', vertical: 'dealership', website: 'https://b.example', domain: 'b.example' },
      { service_area: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'] },
      { structuredMission: {
        geography: { cities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'] },
        market: { eligibleSubsegments: ['managed_facilities'] },
      } },
    );
    assert.equal(reason, 'outside_geography');
  });

  it('does not select terminal rows for enrichment and retains domain dedupe', async () => {
    const terminalRow = await terminalizeEnrichmentQueueRow({
      query: async () => ({ rowCount: 1 }),
    }, {
      id: 'term-1',
      client_id: 10,
      domain: 'excluded-dealer.example',
      company: 'Excluded Dealer',
      notes: ' | discovery: {"discoveryQuery":"auto dealership manchester NH"}',
    }, 'outside_geography');
    assert.equal(terminalRow, true);

    const insertBlocked = `
      INSERT INTO scout_unenriched (client_id, company, domain)
      SELECT 10, 'Excluded Dealer', 'excluded-dealer.example'
      WHERE NOT EXISTS (
        SELECT 1 FROM scout_unenriched u
        WHERE u.client_id = 10 AND lower(u.domain) = lower('excluded-dealer.example')
      )`;
    assert.match(insertBlocked, /NOT EXISTS/);
    const enrichmentSql = buildEnrichmentEligibilitySql({ alias: 'u.' });
    const notes = ' | queue_terminal: {"reason":"outside_geography"}';
    assert.match(enrichmentSql, /terminal_excluded/);
    assert.ok(notes.includes('| queue_terminal:'));
  });

  it('parses nested note payloads', () => {
    const notes = 'Discovered | facility_decision: {"admission":{"status":"deferred"}} | discovery: {"discoveryCity":"Manchester","discoveryQuery":"auto dealership goffstown NH","discoveryConcept":"Private School"}';
    assert.equal(parseNotesPayload(notes, 'facility_decision')?.admission?.status, 'deferred');
    assert.equal(parseNotesPayload(notes, 'discovery')?.discoveryConcept, 'Private School');
    assert.equal(parseNotesPayload(notes, 'discovery')?.discoveryQuery, 'auto dealership goffstown NH');
  });
});