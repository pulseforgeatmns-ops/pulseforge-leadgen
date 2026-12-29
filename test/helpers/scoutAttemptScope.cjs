'use strict';

// Supplement the frozen reviewer on a temporary copy of the two-cycle fixture.
// Only the transaction staging the synthetic fault has elevated privileges.
const assert = require('node:assert/strict');
const { Client } = require('pg');
const { canonicalQualificationForCandidate } = require('../../services/acquisitionFacilityBuyerQualification');
const guard = require('./denyExternalProviders.cjs');

module.exports = async ({ local, sub }) => {
  assert.equal(local.hostname, '127.0.0.1');
  const db = new Client({ connectionString:local.href });
  await db.connect();
  const one = async (text, args) => {
    const { rows } = await db.query(text, args);
    assert.equal(rows.length, 1);
    return rows[0];
  };
  const counts = () => one(`SELECT
    (SELECT count(*) FROM acquisition_candidate_decisions)::int AS decisions,
    (SELECT count(*) FROM acquisition_outbound_events)::int AS events,
    (SELECT count(*) FROM api_usage_events)::int AS usage,
    (SELECT count(*) FROM acquisition_outbound_items)::int AS outbound`);
  try {
    const { rows } = await db.query(`SELECT h.payload AS handoff, c.id, c.payload AS attempt
      FROM acquisition_outbound_events h
      JOIN acquisition_outbound_events a ON a.tenant_id=h.tenant_id AND a.id=h.payload->>'admissionId'
        AND a.event_type='scout_autonomous_admission'
      JOIN acquisition_outbound_events c ON c.tenant_id=h.tenant_id AND c.program_id=h.program_id
        AND c.event_type='scout_autonomous_candidate' AND c.payload->'identity'=a.payload->'identity'
        AND c.payload->>'fence'=h.payload->>'fence'
      WHERE h.tenant_id='10' AND h.event_type='scout_autonomous_handoff' ORDER BY h.created_at,h.id`);
    assert.equal(rows.length, 2);
    const before = await counts();
    assert.equal(before.outbound, 0);
    async function check({handoff:h}, allowed) {
      const crm = await one('SELECT * FROM prospects WHERE client_id=10 AND id=$1 AND company_id=$2',
        [h.prospectId,h.companyId]);
      for (const candidateId of [h.queueId,h.prospectId]) {
        const read = await canonicalQualificationForCandidate(db,{
          tenantId:'10',candidateId,crm,missionId:h.missionId,programId:h.programId,
        });
        assert.equal(read.ok,allowed);
        if (allowed) assert.equal(read.decision.id,h.decisionId);
        else {
          assert.equal(read.code,'qualification_identity_mismatch');
          assert.equal(read.decision,undefined);
        }
      }
    }
    for (const key of ['missionId','programId']) {
      const [target,other] = rows;
      assert.equal(target.attempt[key],target.handoff[key]);
      for (const [label,value] of [['missing',undefined],['null',null],['empty',''],['conflict','foreign']]) {
        await sub.test('candidate receipt '+key+' '+label,async () => {
          await db.query('BEGIN');
          try {
            const changed = {...target.attempt,[key]:value};
            if (value === undefined) delete changed[key];
            const updated = await one(`UPDATE acquisition_outbound_events SET payload=$2
              WHERE tenant_id='10' AND id=$1 RETURNING payload,program_id`, [target.id,changed]);
            assert.deepEqual(updated.payload,changed);
            assert.equal(updated.program_id,target.handoff.programId);
            await db.query('SET LOCAL ROLE pulseforge_runtime');
            const role = await one("SELECT current_user AS name,current_setting('server_version') AS version");
            assert.deepEqual(role,{name:'pulseforge_runtime',version:'18.7'});
            await check(target,false);
            await check(other,true);
            assert.deepEqual(await counts(),before);
          } finally { await db.query('ROLLBACK'); }
          const saved = await one('SELECT payload FROM acquisition_outbound_events WHERE id=$1',[target.id]);
          assert.deepEqual(saved.payload,target.attempt);
        });
      }
    }
    await db.query('BEGIN READ ONLY');
    try {
      await db.query('SET LOCAL ROLE pulseforge_runtime');
      for (const row of rows) await check(row,true);
      assert.deepEqual(await counts(),before);
      assert.equal(guard.attempts(),0);
      sub.diagnostic('RESTORED_R '+JSON.stringify({winners:rows.length,counts:before,external:guard.attempts()}));
    } finally { await db.query('ROLLBACK'); }
  } finally { await db.end(); }
};
