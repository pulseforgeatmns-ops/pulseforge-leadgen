'use strict';

const VIEWPORTS = new Set(['desktop','tablet','mobile']);
function invalid(field) { const e = new Error(`Invalid Sketch Studio snapshot: ${field}`); e.code = 'sketch_snapshot_invalid'; throw e; }
function text(v, f) { if (typeof v !== 'string' || !v.trim() || v.length > 512) invalid(f); }
function optional(v, f) { if (v !== null) text(v, f); }
function validateSketchStudioSnapshotV1(s) {
  if (!s || typeof s !== 'object' || Array.isArray(s) || Object.getPrototypeOf(s) !== Object.prototype) invalid('snapshot');
  const keys = ['schemaVersion','tenantId','actorId','objectiveId','siteId','selectedRevisionId',
    'comparedRevisionId','viewport','inspectorOpen','taskId','originView','version'];
  if (Reflect.ownKeys(s).some(k => !keys.includes(k) || !Object.hasOwn(Object.getOwnPropertyDescriptor(s,k),'value'))) invalid('snapshot');
  if (s.schemaVersion !== 'sketch.studio.snapshot.v1') invalid('schemaVersion');
  for (const k of ['tenantId','actorId','objectiveId','siteId','originView']) text(s[k], k);
  for (const k of ['selectedRevisionId','comparedRevisionId','taskId']) optional(s[k], k);
  if (s.comparedRevisionId && !s.selectedRevisionId) invalid('comparedRevisionId');
  if (!VIEWPORTS.has(s.viewport) || typeof s.inspectorOpen !== 'boolean') invalid('presentation');
  if (!Number.isSafeInteger(s.version) || s.version < 0) invalid('version');
  return Object.freeze({ ...s });
}
async function saveStudioSnapshot(store, auth, input) {
  const s = validateSketchStudioSnapshotV1(input);
  if (!auth || !auth.authenticated || String(auth.tenantId) !== s.tenantId || auth.actorId !== s.actorId) invalid('authorization');
  return store.tx(async q => {
    const site = (await q.query('SELECT objective_id FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2', [s.tenantId,s.siteId])).rows[0];
    if (!site || site.objective_id !== s.objectiveId) invalid('site');
    for (const id of [s.selectedRevisionId,s.comparedRevisionId].filter(Boolean)) {
      if (!(await q.query('SELECT 1 FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND revision_id=$3', [s.tenantId,s.siteId,id])).rows[0]) invalid('revision');
    }
    const existing = (await q.query('SELECT version FROM sketch_studio_views WHERE tenant_id=$1 AND actor_id=$2 AND site_id=$3',
      [s.tenantId,s.actorId,s.siteId])).rows[0];
    if (!existing && s.version !== 0) invalid('stale_version');
    // The conditional upsert covers both first insert (version must be zero)
    // and concurrent updates without trusting a client-supplied task state.
    const { rows } = await q.query(`INSERT INTO sketch_studio_views(tenant_id,actor_id,site_id,objective_id,snapshot,version)
      VALUES($1,$2,$3,$4,$5,1)
      ON CONFLICT(tenant_id,actor_id,site_id) DO UPDATE SET snapshot=EXCLUDED.snapshot,
        version=sketch_studio_views.version+1,updated_at=clock_timestamp()
      WHERE sketch_studio_views.version=$6 RETURNING version`,
    [s.tenantId,s.actorId,s.siteId,s.objectiveId,JSON.stringify({ ...s, version:s.version+1 }),s.version]);
    if (!rows[0]) invalid('stale_version');
    return validateSketchStudioSnapshotV1({ ...s, version:Number(rows[0].version) });
  });
}
async function restoreStudioSnapshot(store, auth, { tenantId, actorId, siteId }) {
  if (!auth || !auth.authenticated || String(auth.tenantId) !== String(tenantId) || auth.actorId !== actorId) invalid('authorization');
  const row = (await store.db.query(`SELECT v.snapshot,s.objective_id FROM sketch_studio_views v JOIN sketch_sites s
    ON s.tenant_id=v.tenant_id AND s.site_id=v.site_id WHERE v.tenant_id=$1 AND v.actor_id=$2 AND v.site_id=$3`, [tenantId,actorId,siteId])).rows[0];
  if (!row) return null;
  const s = validateSketchStudioSnapshotV1(row.snapshot);
  if (s.objectiveId !== row.objective_id) invalid('site');
  for (const id of [s.selectedRevisionId,s.comparedRevisionId].filter(Boolean)) {
    if (!(await store.db.query('SELECT 1 FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND revision_id=$3', [tenantId,siteId,id])).rows[0]) invalid('revision');
  }
  return s; // Restoring is read-only and never starts work.
}
async function restoreStudioState(store, auth, identity, taskReader) {
  if (typeof taskReader !== 'function') invalid('taskReader');
  const snapshot = await restoreStudioSnapshot(store, auth, identity);
  if (!snapshot) return { snapshot:null, task:null };
  if (!snapshot.taskId) return { snapshot, task:null };
  const task = await taskReader({ tenantId:snapshot.tenantId, objectiveId:snapshot.objectiveId, taskId:snapshot.taskId });
  if (!task || String(task.tenantId) !== snapshot.tenantId || task.objectiveId !== snapshot.objectiveId
    || task.taskId !== snapshot.taskId) invalid('task');
  if (!['requested','queued','blocked_dependency','claimed','running','awaiting_verification',
    'recovery_required','completed','failed','cancelled','escalated'].includes(task.state)) invalid('task.state');
  return { snapshot, task:Object.freeze({ taskId:task.taskId, state:task.state }) };
}
module.exports = { validateSketchStudioSnapshotV1, saveStudioSnapshot, restoreStudioSnapshot, restoreStudioState };
