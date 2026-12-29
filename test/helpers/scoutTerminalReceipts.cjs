'use strict';

const assert = require('node:assert/strict');
const {Client} = require('pg');
const {canonicalQualificationForCandidate: read} = require('../../services/acquisitionFacilityBuyerQualification');
const guard = require('./denyExternalProviders.cjs');

module.exports = async function receipts(local, sub, driver) {
  assert.equal(local.hostname,'127.0.0.1');
  const db = new Client({connectionString:local.href});
  await db.connect();
  const rows = async (sql,args) => (await db.query(sql,args)).rows;
  const counts = () => rows(`SELECT (SELECT count(*) FROM acquisition_candidate_decisions)::int decisions,
    (SELECT count(*) FROM acquisition_outbound_events)::int events,
    (SELECT count(*) FROM api_usage_events)::int usage,
    (SELECT count(*) FROM acquisition_outbound_items)::int outbound`);
  try {
    const winners = await rows(`SELECT h.payload, q.notes,q.enrichment_attempts,q.last_attempt_at
      FROM acquisition_outbound_events h
      JOIN scout_unenriched q ON q.client_id=10 AND q.id::text=h.payload->>'queueId'
      WHERE h.tenant_id='10' AND h.event_type=$1 ORDER BY h.created_at,h.id`,[driver+'_handoff']);
    assert.ok(winners.length>=2);
    const before = await counts();
    assert.equal(before[0].outbound,0);
    const [{payload:h,notes,enrichment_attempts},other] = winners;
    const marker = ' | queue_terminal: ';
    const [prefix,raw] = notes.split(marker);
    assert.equal(enrichment_attempts,3);
    const canonical = JSON.parse(raw);
    assert.equal(canonical.reason,'canonical_promotion');
    assert.equal(canonical.prospectId,h.prospectId);
    const legacy = {version:'queue-terminal-v1',reason:'promoted',prospectId:h.prospectId};
    const serialize = obj => prefix+marker+JSON.stringify(obj);
    const cases = [
      ['original',notes,3,true], ['legacy',serialize(legacy),1,true],
      ['absent',prefix,3], ['invalid JSON',prefix+marker+'{',3],
      ['duplicate',notes+marker+raw,3], ['mixed',notes+marker+JSON.stringify(legacy),3],
      ['repeated key',notes.slice(0,-1)+',"version":"queue-terminal-v1"}',3],
      ['cross-prospect legacy',serialize({...legacy,prospectId:other.payload.prospectId}),1],
      ['cross-prospect canonical',serialize({...canonical,prospectId:other.payload.prospectId}),3],
      ['unrelated source',other.notes,3], ['prefix changed',notes.replace(prefix,'changed '+prefix),3],
      ['wrong count',notes,2],['past ceiling',notes,4],['legacy count',notes,1],
      ['canonical count',serialize(legacy),3],['extra field',serialize({...canonical,unsourced:true}),3],
      ['missing clock',serialize({...canonical,at:undefined}),3],
      ['invalid clock',serialize({...canonical,at:'2027-02-30T00:00:00.000Z'}),3],
      ['legacy with evidence',serialize({...canonical,reason:'promoted'}),1],
      ['canonical without evidence',serialize({...legacy,reason:'canonical_promotion'}),3],
      ...['version','reason','domain','company','location','vertical','discovery','facilityDecision','placeId']
        .flatMap(key=>[[key+' missing',serialize({...canonical,[key]:undefined}),3],
          [key+' changed',serialize({...canonical,[key]:'foreign-value'}),3]]),
    ];
    const verify = async (receipt,ok,code) => {
      const [crm] = await rows('SELECT * FROM prospects WHERE id=$1 AND company_id=$2 AND client_id=10',
        [receipt.prospectId,receipt.companyId]);
      assert.ok(crm);
      for (const candidateId of [receipt.queueId,receipt.prospectId]) {
        const result = await read(db,{tenantId:'10',candidateId,crm,programId:receipt.programId,missionId:receipt.missionId});
        assert.equal(result.ok,ok);
        if (ok) assert.equal(result.decision.id,receipt.decisionId);
        else {
          assert.equal(result.code,code);
          assert.equal(result.decision,undefined);
        }
      }
    };
    for (const [name,value,n,ok=false] of cases) await sub.test(driver+' terminal '+name,async()=>{
      await db.query('BEGIN');
      try {
        await db.query('SET LOCAL ROLE pulseforge_runtime');
        const [runtime] = await rows("SELECT current_user AS role,current_setting('server_version') AS version");
        assert.deepEqual(runtime,{role:'pulseforge_runtime',version:'18.7'});
        const changed = await db.query('UPDATE scout_unenriched SET notes=$1,enrichment_attempts=$2 WHERE id=$3 AND client_id=10',[value,n,h.queueId]);
        assert.equal(changed.rowCount,1);
        // Fixed intake verifies the consumed grant (including the original
        // queue hash) before the shared digest check.
        const consumedGrant = driver==='scout_queue' && name==='prefix changed';
        await verify(h,ok,consumedGrant?'scout_queue_admission':'qualification_identity_mismatch');
        await verify(other.payload,true);
        assert.deepEqual(await counts(),before);
      } finally { await db.query('ROLLBACK'); }
    });
    const [saved] = await rows('SELECT notes,enrichment_attempts FROM scout_unenriched WHERE id=$1',[h.queueId]);
    assert.deepEqual(saved,{notes,enrichment_attempts});
    assert.deepEqual(await counts(),before);
    assert.equal(guard.attempts(),0);
    sub.diagnostic('RECEIPTS_S '+JSON.stringify({driver,winners:winners.length,cases:cases.length,before,external:guard.attempts()}));
  } finally {await db.end();}
};
