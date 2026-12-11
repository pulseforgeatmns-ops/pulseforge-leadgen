'use strict';

const { restoreStudioState } = require('./StudioSnapshot');

const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const ENTRIES = new Set(['max_conversation', 'sketch_objective', 'objective_artifact', 'command_deck_link']);
function invalid(code) { const error = new Error(code); error.code = code; throw error; }
function validateStudioOpenIntentV1(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || Object.keys(value).some(key => !['schemaVersion','tenantId','objectiveId','siteId','entry','revisionId','artifactId'].includes(key))) invalid('sketch_studio_intent_invalid');
  if (value.schemaVersion !== 'sketch.studio.open.v1' || !ENTRIES.has(value.entry)) invalid('sketch_studio_intent_invalid');
  for (const key of ['tenantId','objectiveId','siteId']) if (!ID.test(value[key] || '')) invalid('sketch_studio_intent_invalid');
  for (const key of ['revisionId','artifactId']) if (value[key] != null && !ID.test(value[key])) invalid('sketch_studio_intent_invalid');
  if (value.entry === 'objective_artifact' && !value.artifactId) invalid('sketch_studio_intent_invalid');
  return Object.freeze({ ...value, revisionId: value.revisionId || null, artifactId: value.artifactId || null });
}

function validateWorkspaceReturnContextV1(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || Object.keys(value).some(key => !['schemaVersion','view','focusId','scrollX','scrollY','maxWasOpen','maxDraft'].includes(key))) invalid('sketch_studio_return_invalid');
  if (value.schemaVersion !== 'sketch.workspace.return.v1' || !['living_workspace','max_workspace'].includes(value.view)
    || (value.focusId !== null && (typeof value.focusId !== 'string' || value.focusId.length > 128))
    || !Number.isFinite(value.scrollX) || !Number.isFinite(value.scrollY)
    || typeof value.maxWasOpen !== 'boolean' || typeof value.maxDraft !== 'string' || value.maxDraft.length > 100000) invalid('sketch_studio_return_invalid');
  return Object.freeze({ ...value });
}

// Read only. Site, snapshot, revision and task are all constrained by the authenticated tenant.
async function readStudioShell({ db, auth, intent }) {
  const open = validateStudioOpenIntentV1(intent);
  if (!auth?.authenticated || !auth.actorId || String(auth.tenantId) !== open.tenantId) invalid('sketch_studio_forbidden');
  const site = (await db.query(`SELECT objective_id,current_revision_id,approved_revision_id
    FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2`, [open.tenantId,open.siteId])).rows[0];
  if (!site || site.objective_id !== open.objectiveId) invalid('sketch_studio_not_found');
  if (open.revisionId && !(await db.query(`SELECT 1 FROM sketch_revisions
    WHERE tenant_id=$1 AND site_id=$2 AND objective_id=$3 AND revision_id=$4`,
    [open.tenantId,open.siteId,open.objectiveId,open.revisionId])).rows[0]) invalid('sketch_studio_not_found');
  if (open.artifactId && !(await db.query(`SELECT 1 FROM sketch_artifacts a JOIN sketch_revisions r
    ON r.tenant_id=a.tenant_id AND r.site_id=a.site_id AND r.revision_id=a.revision_id
    WHERE a.tenant_id=$1 AND a.site_id=$2 AND r.objective_id=$3 AND a.artifact_id=$4
    AND ($5::text IS NULL OR a.revision_id=$5)`,
    [open.tenantId,open.siteId,open.objectiveId,open.artifactId,open.revisionId])).rows[0]) invalid('sketch_studio_not_found');
  const state = await restoreStudioState({ db }, auth,
    { tenantId:open.tenantId, actorId:auth.actorId, siteId:open.siteId },
    async ({ tenantId, objectiveId, taskId }) => {
      const row = (await db.query(`SELECT id,tenant_id,objective_id,state FROM max_durable_execution_tasks
        WHERE tenant_id=$1 AND objective_id=$2 AND id=$3::uuid AND specialist='sketch'`,
        [tenantId,objectiveId,taskId])).rows[0];
      return row && { taskId:String(row.id), tenantId:row.tenant_id, objectiveId:row.objective_id, state:row.state };
    });
  return Object.freeze({ schemaVersion:'sketch.studio.shell.v1', tenantId:open.tenantId,
    objectiveId:open.objectiveId, siteId:open.siteId,
    currentRevisionId:site.current_revision_id, approvedRevisionId:site.approved_revision_id,
    snapshot:state.snapshot, task:state.task });
}

module.exports = { validateStudioOpenIntentV1, validateWorkspaceReturnContextV1, readStudioShell };
