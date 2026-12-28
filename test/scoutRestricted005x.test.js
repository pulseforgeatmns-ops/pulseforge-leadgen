'use strict';
// Scout P0 recovery (A + D) on disposable PostgreSQL: research-candidate
// accounting in the grant receipt, and research-only tickets that need website
// evidence are parked instead of being re-evaluated every cycle. Synthetic
// Places only; no website, provider or production database is reached.
const deny = require('./helpers/denyExternalProviders.cjs');
const test = require('node:test'), assert = require('node:assert/strict');
const { startResearchOnlyHarness, placesFetch } = require('./helpers/scoutResearchOnlyFixture');

const quiet = { log() {}, warn() {}, error() {} };
const iso = ms => new Date(Math.floor((Date.now() + ms) / 1000) * 1000).toISOString();

// The research fixture contains only part of the release schema. Exercise the
// existing policy's relation grants here. Full preflight runs in databaseRuntimePostgres.
test('005X restricted mission and research grant retain the permanent quarantine lock', {timeout:120000}, async t => {
  const h = await startResearchOnlyHarness({runtime:true});
  let pool;
  t.after(async () => { await pool?.end(); await h.close(); });
  const {ROLE, inventory} = require('../scripts/database/runtime-policy.cjs');
  await h.pool.query('CREATE ROLE pulseforge_runtime LOGIN NOINHERIT NOCREATEDB NOCREATEROLE; GRANT USAGE ON SCHEMA public TO pulseforge_runtime');
  const findings = [];
  const plan = await inventory(h.pool,findings);
  for (const {name,type,rights} of plan.changes) {
    if (type === 'FUNCTION') continue;
    assert.match(name,/^[a-z_][a-z0-9_]*$/);
    // The minimal outbound fixture lacks the lifecycle INSERT columns.
    // Research has no use for that operation.
    for (const right of rights) {
      if (name === 'acquisition_outbound_lifecycle' && right.startsWith('INSERT')) continue;
      await h.pool.query(`GRANT ${right} ON ${type} public.${name} TO ${ROLE}`);
    }
  }
  const url = new URL(h.postgres.connectionString);
  url.username = ROLE;
  pool = new (require('pg').Pool)({connectionString:url.href});
  await pool.query('SELECT id FROM scout_research_missions LIMIT 0');
  assert.equal((await pool.query("SELECT has_schema_privilege(current_user,'public','CREATE') AS allowed")).rows[0].allowed,false);
  process.env.PF_PREPARED_RUNTIME_SCHEMA='1';
  const grants = require('../services/scoutResearchOnlyGrant');
  const missions = require('../services/scoutResearchMission');
  await h.pool.query(`INSERT INTO api_spend_policies(provider,daily_request_limit,monthly_request_limit,daily_usd_limit,monthly_usd_limit,paused,updated_by)
    VALUES('google_places',NULL,NULL,50,500,false,'operator')`);

  const missionPreview = await missions.previewResearchMission(pool, { approvalRef: 'synthetic-accounting-mission' }, h.actor);
  const research = await missions.installResearchMission(pool, { approvalRef: 'synthetic-accounting-mission',
    mission: missionPreview.mission, missionHash: missionPreview.missionHash }, h.actor);
  const grantPreview = await grants.previewResearchOnlyGrant(pool, { approvalRef: 'synthetic-accounting-grant', expiresAt: iso(86400000),
    statement: 'Synthetic operator approval for research-only Scout discovery.', researchMissionId: research.missionId }, h.actor);
  assert.deepEqual(grantPreview.blockers, []);
  const input = {manifest:grantPreview.manifest,manifestHash:grantPreview.manifestHash};
  const install = () => grants.installResearchOnlyGrant(pool,input,h.actor);
  await assert.rejects(install(),{code:'42883'});
  assert.equal((await pool.query('SELECT FROM scout_research_only_grants')).rowCount,0);
  const owner = await h.pool.connect();
  try {
    await owner.query('BEGIN');
    await require('../scripts/database/runtime-operations.cjs').installOperations(owner,ROLE,{quarantineOnly:true});
    await owner.query('COMMIT');
  } finally { owner.release(); }
  const hash = input.manifest.quarantineDecisionHash;
  const lock = 'SELECT public.pf_runtime_lock_quarantine($1) AS locked';
  assert.equal((await pool.query(lock,['0'.repeat(64)])).rows[0].locked,false);
  for (const sql of ['UPDATE anchor_email_quarantines SET id=id','DELETE FROM anchor_email_quarantines',
    'INSERT INTO anchor_email_quarantines DEFAULT VALUES']) await assert.rejects(pool.query(sql),{code:'42501'});
  await h.pool.query('CREATE ROLE unrelated LOGIN; GRANT USAGE ON SCHEMA public TO unrelated');
  url.username='unrelated';
  const other = new (require('pg').Pool)({connectionString:url.href});
  try { await assert.rejects(other.query(lock,[hash]),{code:'42501'}); } finally { await other.end(); }
  const client = await pool.connect();
  const contender = await h.pool.connect();
  try {
    await client.query('BEGIN');
    assert.equal((await client.query(lock,[hash])).rows[0].locked,true);
    const competing = () => contender.query('SELECT id FROM anchor_email_quarantines WHERE decision_hash=$1 FOR UPDATE NOWAIT',[hash]);
    await assert.rejects(competing(),{code:'55P03'});
    await client.query('COMMIT');
    assert.equal((await competing()).rowCount,1);
  } finally { client.release(true); contender.release(); }
  const changed = {...input.manifest,quarantineDecisionHash:'0'.repeat(64)};
  const digest = require('../services/scoutBoundedAcquisitionBudget').hash;
  await assert.rejects(grants.installResearchOnlyGrant(pool,{manifest:changed,manifestHash:digest(changed)},h.actor),
    {code:'research_only_quarantine_binding_missing'});
  const mid=input.manifest.missionId;
  const original=(await h.pool.query('SELECT objective FROM acquisition_missions WHERE id=$1',[mid])).rows[0];
  await h.pool.query("UPDATE acquisition_missions SET objective='changed' WHERE id=$1",[mid]);
  try { await assert.rejects(install(),{code:'research_only_mission_changed'}); }
  finally { await h.pool.query('UPDATE acquisition_missions SET objective=$2 WHERE id=$1',[mid,original.objective]); }
  const alternate = {...input.manifest,approvalRef:'other-approval'};
  const grant = await install();
  await assert.rejects(grants.installResearchOnlyGrant(pool,{manifest:alternate,manifestHash:digest(alternate)},h.actor),
    {code:'research_only_other_grant_open'});
  assert.equal(grant.installed,true);
  assert.equal((await install()).idempotent,true);
  const places = placesFetch({unclassifiable:true});
  globalThis.fetch=places.fetchImpl;
  const {runMaxOutboundControlLoop} = require('../services/maxOutboundControlLoop');
  const first = await runMaxOutboundControlLoop({pool,tenantId:'10',cycleId:'restricted-accounting',logger:quiet,
    runPreparationRefill:async()=>assert.fail('preparation must stay closed')});
  assert.equal(first.researchOnly?.status,'completed',JSON.stringify(first.researchOnly));
  const receipt = await grants.inspectResearchOnlyGrant(pool,grant.grantId);
  assert.ok(receipt.reservedUsdMicros>0);
  assert.ok((await pool.query('SELECT FROM scout_research_candidates WHERE grant_id=$1',[grant.grantId])).rowCount>0,JSON.stringify(first.researchOnly));
  await grants.revokeResearchOnlyGrant(pool,{grantId:grant.grantId,approvalReference:'synthetic-close'},{kind:'operator_cli'});
  await assert.rejects(install(),{code:'research_only_grant_revoked'});
  const short = await grants.previewResearchOnlyGrant(pool,{approvalRef:'expiration-test',expiresAt:iso(2500),
    statement:'Synthetic operator approval for research-only Scout discovery.',researchMissionId:research.missionId},h.actor);
  await new Promise(resolve=>setTimeout(resolve,3000));
  await assert.rejects(grants.installResearchOnlyGrant(pool,{manifest:short.manifest,manifestHash:short.manifestHash},h.actor),
    {code:'research_only_grant_window_inactive'});
  assert.equal(deny.attempts(),0);
});
