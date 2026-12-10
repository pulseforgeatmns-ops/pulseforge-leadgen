'use strict';

/** Non-executing Stage A. Production has no approved target/brand/Paige readers yet. */
const { createExecutionRequest } = require('../../acquisition-mission/ExecutionRequest');
const { validateSketchAdmissionProposalV1, createSketchAdmissionContextSnapshotV1,
  validateSketchAdmissionContextSnapshotV1 } = require('./StageAContracts');
const { createHash } = require('node:crypto');
const FIXTURE_SERVICES = new WeakSet();
function fail(code) { const e = new Error(code); e.code = code; throw e; }
const hash = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
function scope(cer, context, p) {
  if (!cer || cer.intent !== 'SKETCH_ADMISSION' || !Object.isFrozen(cer) || cer.missionId !== null
      || cer.runtimeOwner !== 'max_objective' || !cer.payload || Object.keys(cer.payload).join() !== 'sketchProposal') fail('sketch_stage_a_cer_invalid');
  if (!context || !context.tenantId || !context.authorizedTenantId || !context.authenticatedActorId
      || String(context.tenantId) !== p.tenantId || String(context.authorizedTenantId) !== p.tenantId
      || String(context.authenticatedActorId) !== p.actor.id || cer.operatorId !== p.actor.id
      || cer.objective !== p.objective.id || cer.source !== p.source
      || String(cer.metadata?.tenantId || '') !== p.tenantId) fail('sketch_stage_a_unauthorized');
}
function createStageAService({db, authorize, resolveContext, fixtureOnly = false} = {}) {
  if (!db || typeof db.connect !== 'function' || typeof authorize !== 'function' || typeof resolveContext !== 'function') fail('sketch_stage_a_dependencies_unavailable');
  // Authoritative production readers are a separate approval dependency.
  if (!fixtureOnly || !process.env.NODE_TEST_CONTEXT) fail('sketch_stage_a_sources_unavailable');
  const service = Object.freeze({
    async record(cer, context) {
      const p = validateSketchAdmissionProposalV1(cer?.payload?.sketchProposal);
      scope(cer, context, p);
      const allowed = await authorize({db, context, proposal:p});
      if (allowed !== true) fail('sketch_stage_a_unauthorized');
      const resolved = await resolveContext({db, context, proposal:p});
      if (!resolved || !resolved.authoritative) fail('sketch_stage_a_sources_unavailable');
      if (resolved.synthetic === true && !fixtureOnly) fail('sketch_stage_a_fixture_forbidden');
      const snapshot = validateSketchAdmissionContextSnapshotV1(resolved.snapshot);
      const expected = createSketchAdmissionContextSnapshotV1(p,{synthetic:resolved.synthetic === true});
      if (snapshot.canonicalHash !== expected.canonicalHash || snapshot.tenantId !== p.tenantId
          || snapshot.objective.id !== p.objective.id) fail('sketch_stage_a_context_conflict');
      const client = await db.connect();
      try {
        await client.query('BEGIN');
        const old = (await client.query(`SELECT * FROM sketch_cer_admission_identities
          WHERE tenant_id=$1 AND logical_request_key=$2 FOR UPDATE`,[p.tenantId,p.logicalRequestKey])).rows[0];
        if (old && old.admission_fingerprint !== p.admissionFingerprint) fail('sketch_admission_identity_conflict');
        if (old) {
          const saved = (await client.query(`SELECT snapshot FROM sketch_admission_context_snapshots
            WHERE tenant_id=$1 AND snapshot_hash=$2`,[p.tenantId,old.snapshot_hash])).rows[0];
          if (!saved || validateSketchAdmissionContextSnapshotV1(saved.snapshot).canonicalHash !== snapshot.canonicalHash
              || old.objective_id !== p.objective.id || old.synthetic !== snapshot.synthetic) fail('sketch_stage_a_integrity');
          await client.query('COMMIT');
          return Object.freeze({admitted:false,status:old.state,reason:'sketch_stage_a_nonexecuting',
            cerId:old.cer_id,tenantId:p.tenantId,objectiveId:p.objective.id,snapshotHash:old.snapshot_hash,replay:true});
        }
        // Ignore the caller's CER ID. Only this trusted path mints the durable one.
        const canonical = createExecutionRequest({intent:'SKETCH_ADMISSION',source:p.source,operatorId:p.actor.id,
          objective:p.objective.id,runtimeOwner:'max_objective',missionId:null,
          payload:{sketchProposal:p},metadata:{tenantId:p.tenantId}});
        await client.query(`INSERT INTO sketch_admission_context_snapshots
          (tenant_id,snapshot_hash,objective_id,snapshot,synthetic) VALUES($1,$2,$3,$4,$5)
          ON CONFLICT(tenant_id,snapshot_hash) DO NOTHING`,[p.tenantId,snapshot.canonicalHash,p.objective.id,JSON.stringify(snapshot),snapshot.synthetic]);
        const persistedSnapshot = (await client.query(`SELECT snapshot,objective_id,synthetic FROM sketch_admission_context_snapshots
          WHERE tenant_id=$1 AND snapshot_hash=$2`,[p.tenantId,snapshot.canonicalHash])).rows[0];
        if (!persistedSnapshot || persistedSnapshot.objective_id !== p.objective.id || persistedSnapshot.synthetic !== snapshot.synthetic
            || validateSketchAdmissionContextSnapshotV1(persistedSnapshot.snapshot).canonicalHash !== snapshot.canonicalHash) fail('sketch_stage_a_integrity');
        const inserted = (await client.query(`INSERT INTO sketch_cer_admission_identities
          (tenant_id,logical_request_key,admission_fingerprint,cer_id,objective_id,snapshot_hash,state,synthetic)
          VALUES($1,$2,$3,$4,$5,$6,'proposal_recorded',$7)
          ON CONFLICT(tenant_id,logical_request_key) DO NOTHING RETURNING *`,
        [p.tenantId,p.logicalRequestKey,p.admissionFingerprint,canonical.id,p.objective.id,snapshot.canonicalHash,snapshot.synthetic])).rows[0];
        if (!inserted) {
          const winner=(await client.query(`SELECT * FROM sketch_cer_admission_identities
            WHERE tenant_id=$1 AND logical_request_key=$2`,[p.tenantId,p.logicalRequestKey])).rows[0];
          if (!winner || winner.admission_fingerprint!==p.admissionFingerprint || winner.snapshot_hash!==snapshot.canonicalHash) fail('sketch_admission_identity_conflict');
          await client.query('COMMIT');
          return Object.freeze({admitted:false,status:winner.state,reason:'sketch_stage_a_nonexecuting',
            cerId:winner.cer_id,tenantId:p.tenantId,objectiveId:p.objective.id,snapshotHash:winner.snapshot_hash,replay:true});
        }
        const detail={cerId:canonical.id,admissionFingerprint:p.admissionFingerprint,snapshotHash:snapshot.canonicalHash,synthetic:snapshot.synthetic};
        await client.query(`INSERT INTO sketch_cer_admission_events
          (tenant_id,logical_request_key,event_key,event_type,detail,detail_hash)
          VALUES($1,$2,$3,'proposal_recorded',$4,$5)`,
        [p.tenantId,p.logicalRequestKey,`proposal:${p.admissionFingerprint}`,JSON.stringify(detail),hash(detail)]);
        await client.query('COMMIT');
        return Object.freeze({admitted:false,status:'proposal_recorded',reason:'sketch_stage_a_nonexecuting',
          cerId:canonical.id,tenantId:p.tenantId,objectiveId:p.objective.id,snapshotHash:snapshot.canonicalHash,replay:false});
      } catch (error) { await client.query('ROLLBACK').catch(()=>{}); throw error; }
      finally { client.release(); }
    },
  });
  if (fixtureOnly) FIXTURE_SERVICES.add(service);
  return service;
}
function isFixtureStageAService(value) { return FIXTURE_SERVICES.has(value); }
async function reviewSketchStageA(cer, context) {
  const p = validateSketchAdmissionProposalV1(cer?.payload?.sketchProposal);
  scope(cer,context,p);
  // No production target/brand/Paige reader is approved. Do not accept caller
  // injected readers or fixture data from the router's production context.
  const fixture = context?.sketchStageAFixtureService;
  if (process.env.NODE_TEST_CONTEXT && isFixtureStageAService(fixture)) return fixture.record(cer,context);
  return Object.freeze({admitted:false,status:'blocked',reason:'sketch_stage_a_sources_unavailable',
    tenantId:p.tenantId,objectiveId:p.objective.id,replay:false});
}
module.exports = {createStageAService,reviewSketchStageA,isFixtureStageAService};
