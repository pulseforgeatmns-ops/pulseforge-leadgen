'use strict';

const crypto = require('node:crypto');
const { sha256, validateSketchArtifactManifestV1 } = require('./ArtifactManifest');

function error(code) { const e = new Error(code); e.code = code; return e; }
function need(v, code = 'sketch_unauthorized') { if (!v) throw error(code); }
function sameTenant(auth, tenantId) {
  need(auth && auth.authenticated === true && String(auth.tenantId) === String(tenantId));
}
function canWrite(auth) { need(auth.canWrite === true, 'sketch_write_forbidden'); }
function assertId(v) { need(typeof v === 'string' && /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(v), 'sketch_invalid_id'); }
function view(row) { return row ? { ...row } : null; }

/** Test-only private byte store. Production must inject an approved private provider. */
function createMemoryPrivateBlobs() {
  const data = new Map();
  return Object.freeze({
    async putPrivate({ tenantId, blobId, bytes }) {
      const key = `${tenantId}:${blobId}`;
      const existing = data.get(key);
      if (existing) {
        if (!existing.bytes.equals(bytes)) throw error('sketch_blob_conflict');
        return existing.ref;
      }
      const ref = `private:${crypto.randomUUID()}`;
      data.set(key, { bytes:Buffer.from(bytes), ref });
      return ref;
    },
    async getPrivate({ tenantId, blobId }) {
      const item = data.get(`${tenantId}:${blobId}`);
      if (!item) throw error('sketch_blob_missing');
      return Buffer.from(item.bytes);
    },
    // Test corruption injection. No public path and no production mount.
    corruptForTest(tenantId, blobId, bytes) {
      const item = data.get(`${tenantId}:${blobId}`);
      if (!item) throw error('sketch_blob_missing');
      data.set(`${tenantId}:${blobId}`, { ...item, bytes:Buffer.from(bytes) });
    },
  });
}

class SketchArtifactStore {
  constructor({ db, privateBlobs, taskFenceReader }) {
    need(db && typeof db.connect === 'function', 'sketch_db_required');
    need(privateBlobs && typeof privateBlobs.putPrivate === 'function'
      && typeof privateBlobs.getPrivate === 'function', 'sketch_private_storage_required');
    need(typeof taskFenceReader === 'function', 'sketch_fence_reader_required');
    this.db = db; this.blobs = privateBlobs; this.taskFenceReader = taskFenceReader;
  }
  async assertFence(q, { tenantId, objectiveId, taskId, delegationId, fenceEpoch }) {
    const current = await this.taskFenceReader(q, { tenantId, taskId });
    if (!current || String(current.tenantId) !== String(tenantId) || current.objectiveId !== objectiveId
      || current.delegationId !== delegationId || Number(current.fenceEpoch) !== Number(fenceEpoch)
      || current.active !== true) throw error('sketch_stale_fence');
  }
  async tx(fn) {
    const client = await this.db.connect();
    try {
      await client.query('BEGIN');
      const value = await fn(client);
      await client.query('COMMIT');
      return value;
    } catch (e) { await client.query('ROLLBACK'); throw e; }
    finally { client.release(); }
  }
  async createSite(auth, { tenantId, siteId, objectiveId }) {
    sameTenant(auth, tenantId); canWrite(auth); [siteId, objectiveId].forEach(assertId);
    return this.tx(async q => {
      const { rows } = await q.query(`INSERT INTO sketch_sites(tenant_id,site_id,objective_id)
        VALUES($1,$2,$3) ON CONFLICT(tenant_id,site_id) DO NOTHING RETURNING *`, [tenantId,siteId,objectiveId]);
      if (rows[0]) return view(rows[0]);
      const old = (await q.query('SELECT * FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2', [tenantId,siteId])).rows[0];
      if (old.objective_id !== objectiveId) throw error('sketch_site_conflict');
      return view(old);
    });
  }
  async createRevision(auth, { tenantId, siteId, revisionId, parentRevisionId = null, objectiveId,
    taskId, delegationId, fenceEpoch, logicalKey, inputFingerprint, expectedPointerVersion }) {
    sameTenant(auth, tenantId);
    canWrite(auth);
    [siteId,revisionId,objectiveId,taskId,delegationId,logicalKey].forEach(assertId);
    need(Number.isSafeInteger(fenceEpoch) && fenceEpoch >= 0, 'sketch_stale_fence');
    need(Number.isSafeInteger(expectedPointerVersion) && expectedPointerVersion >= 0, 'sketch_stale_pointer');
    need(/^[a-f0-9]{64}$/.test(inputFingerprint), 'sketch_invalid_fingerprint');
    return this.tx(async q => {
      const site = (await q.query('SELECT * FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2 FOR UPDATE', [tenantId,siteId])).rows[0];
      need(site && site.objective_id === objectiveId, 'sketch_site_missing');
      const prior = (await q.query('SELECT * FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND logical_key=$3', [tenantId,siteId,logicalKey])).rows[0];
      if (prior) {
        if (prior.revision_id !== revisionId || prior.parent_revision_id !== parentRevisionId || prior.input_fingerprint !== inputFingerprint || prior.task_id !== taskId || prior.delegation_id !== delegationId || Number(prior.fence_epoch) !== fenceEpoch) throw error('sketch_replay_conflict');
        return view(prior);
      }
      await this.assertFence(q, { tenantId, objectiveId, taskId, delegationId, fenceEpoch });
      if (Number(site.pointer_version) !== expectedPointerVersion || site.current_revision_id !== parentRevisionId) throw error('sketch_stale_pointer');
      if (parentRevisionId) {
        const parent = (await q.query('SELECT 1 FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND revision_id=$3', [tenantId,siteId,parentRevisionId])).rows[0];
        need(parent, 'sketch_parent_missing');
      }
      const { rows } = await q.query(`INSERT INTO sketch_revisions
        (tenant_id,site_id,revision_id,parent_revision_id,objective_id,task_id,delegation_id,fence_epoch,logical_key,input_fingerprint)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING *`,
      [tenantId,siteId,revisionId,parentRevisionId,objectiveId,taskId,delegationId,fenceEpoch,logicalKey,inputFingerprint]);
      await q.query(`UPDATE sketch_sites SET current_revision_id=$3,pointer_version=pointer_version+1
        WHERE tenant_id=$1 AND site_id=$2`, [tenantId,siteId,revisionId]);
      await q.query(`INSERT INTO sketch_artifact_events(tenant_id,site_id,revision_id,event_type,event_key,detail)
        VALUES($1,$2,$3,'revision_created',$4,$5)`, [tenantId,siteId,revisionId,`revision:${revisionId}`,JSON.stringify({ parentRevisionId })]);
      return view(rows[0]);
    });
  }
  async stageBlob(auth, { tenantId, blobId, bytes, mimeType }) {
    sameTenant(auth, tenantId); canWrite(auth); assertId(blobId);
    need(Buffer.isBuffer(bytes) && bytes.length <= 50_000_000, 'sketch_invalid_blob');
    need(['text/html','application/json','application/zip','image/png','image/webp','text/plain'].includes(mimeType), 'sketch_invalid_mime');
    const digest = sha256(bytes);
    const existing = (await this.db.query('SELECT * FROM sketch_blob_refs WHERE tenant_id=$1 AND blob_id=$2', [tenantId,blobId])).rows[0];
    if (existing) {
      if (existing.sha256 !== digest || Number(existing.byte_length) !== bytes.length || existing.mime_type !== mimeType) throw error('sketch_blob_conflict');
      const stored = await this.blobs.getPrivate({ tenantId, blobId });
      if (sha256(stored) !== digest) throw error('sketch_content_mismatch');
      return Object.freeze({ blobId, sha256:digest, bytes:bytes.length, mimeType });
    }
    const storageRef = await this.blobs.putPrivate({ tenantId, blobId, bytes });
    // An interrupted stage leaves private unreferenced bytes for later retention
    // cleanup. It cannot be retrieved through a manifest until commit succeeds.
    await this.db.query(`INSERT INTO sketch_blob_refs(tenant_id,blob_id,sha256,byte_length,mime_type,storage_ref,state)
      VALUES($1,$2,$3,$4,$5,$6,'staged') ON CONFLICT(tenant_id,blob_id) DO NOTHING`, [tenantId,blobId,digest,bytes.length,mimeType,storageRef]);
    const saved = (await this.db.query('SELECT * FROM sketch_blob_refs WHERE tenant_id=$1 AND blob_id=$2', [tenantId,blobId])).rows[0];
    if (!saved || saved.sha256 !== digest || Number(saved.byte_length) !== bytes.length || saved.mime_type !== mimeType
        || saved.storage_ref !== storageRef) throw error('sketch_blob_conflict');
    return Object.freeze({ blobId, sha256: digest, bytes: bytes.length, mimeType });
  }
  async commitArtifact(auth, { manifest, logicalKey }) {
    const m = validateSketchArtifactManifestV1(manifest);
    sameTenant(auth, m.tenantId); canWrite(auth); assertId(logicalKey);
    const bytes = await this.blobs.getPrivate({ tenantId: m.tenantId, blobId: m.blob.blobId });
    if (sha256(bytes) !== m.blob.sha256 || bytes.length !== m.blob.bytes) throw error('sketch_content_mismatch');
    return this.tx(async q => {
      const revision = (await q.query('SELECT * FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND revision_id=$3', [m.tenantId,m.siteId,m.revisionId])).rows[0];
      need(revision && revision.objective_id === m.objectiveId && revision.task_id === m.taskId && revision.delegation_id === m.delegationId, 'sketch_revision_binding');
      const blob = (await q.query('SELECT * FROM sketch_blob_refs WHERE tenant_id=$1 AND blob_id=$2 FOR UPDATE', [m.tenantId,m.blob.blobId])).rows[0];
      need(blob && blob.sha256 === m.blob.sha256 && Number(blob.byte_length) === m.blob.bytes && blob.mime_type === m.blob.mimeType, 'sketch_blob_binding');
      const prior = (await q.query('SELECT * FROM sketch_artifacts WHERE tenant_id=$1 AND site_id=$2 AND revision_id=$3 AND logical_key=$4', [m.tenantId,m.siteId,m.revisionId,logicalKey])).rows[0];
      if (prior) {
        if (prior.manifest_hash !== m.manifestHash || prior.artifact_id !== m.artifactId) throw error('sketch_replay_conflict');
        return validateSketchArtifactManifestV1(prior.manifest);
      }
      await this.assertFence(q, { tenantId:m.tenantId, objectiveId:m.objectiveId, taskId:m.taskId,
        delegationId:m.delegationId, fenceEpoch:revision.fence_epoch });
      if (m.parentArtifactId) {
        const parent = (await q.query('SELECT 1 FROM sketch_artifacts WHERE tenant_id=$1 AND site_id=$2 AND artifact_id=$3', [m.tenantId,m.siteId,m.parentArtifactId])).rows[0];
        need(parent, 'sketch_parent_artifact_missing');
      }
      await q.query(`UPDATE sketch_blob_refs SET state='committed' WHERE tenant_id=$1 AND blob_id=$2 AND state='staged'`, [m.tenantId,m.blob.blobId]);
      await q.query(`INSERT INTO sketch_artifacts(tenant_id,site_id,revision_id,artifact_id,blob_id,kind,logical_key,manifest,manifest_hash)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, [m.tenantId,m.siteId,m.revisionId,m.artifactId,m.blob.blobId,m.kind,logicalKey,JSON.stringify(m),m.manifestHash]);
      await q.query(`INSERT INTO sketch_artifact_events(tenant_id,site_id,revision_id,event_type,event_key,detail)
        VALUES($1,$2,$3,'artifact_committed',$4,$5)`, [m.tenantId,m.siteId,m.revisionId,`artifact:${m.artifactId}`,JSON.stringify({ kind: m.kind, manifestHash: m.manifestHash })]);
      return m;
    });
  }
  async getArtifact(auth, { tenantId, artifactId }) {
    sameTenant(auth, tenantId); assertId(artifactId);
    const row = (await this.db.query(`SELECT a.manifest,b.state FROM sketch_artifacts a JOIN sketch_blob_refs b
      ON b.tenant_id=a.tenant_id AND b.blob_id=a.blob_id WHERE a.tenant_id=$1 AND a.artifact_id=$2`, [tenantId,artifactId])).rows[0];
    need(row && row.state === 'committed', 'sketch_artifact_missing');
    const manifest = validateSketchArtifactManifestV1(row.manifest);
    const bytes = await this.blobs.getPrivate({ tenantId, blobId: manifest.blob.blobId });
    if (sha256(bytes) !== manifest.blob.sha256 || bytes.length !== manifest.blob.bytes) throw error('sketch_content_mismatch');
    return { manifest, bytes };
  }
  async listArtifacts(auth, { tenantId, siteId, revisionId }) {
    sameTenant(auth, tenantId); [siteId,revisionId].forEach(assertId);
    const { rows } = await this.db.query(`SELECT manifest FROM sketch_artifacts WHERE tenant_id=$1 AND site_id=$2 AND revision_id=$3 ORDER BY created_at,artifact_id`, [tenantId,siteId,revisionId]);
    return rows.map(r => validateSketchArtifactManifestV1(r.manifest));
  }
  async compareRevisions(auth, { tenantId, siteId, leftId, rightId }) {
    sameTenant(auth, tenantId); [siteId,leftId,rightId].forEach(assertId);
    const { rows } = await this.db.query('SELECT revision_id FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND revision_id=ANY($3)', [tenantId,siteId,[leftId,rightId]]);
    need(rows.some(r => r.revision_id === leftId) && rows.some(r => r.revision_id === rightId), 'sketch_revision_missing');
    const [left,right] = await Promise.all([this.listArtifacts(auth,{tenantId,siteId,revisionId:leftId}),this.listArtifacts(auth,{tenantId,siteId,revisionId:rightId})]);
    return { left, right, changed: left.map(x => x.manifestHash).sort().join(':') !== right.map(x => x.manifestHash).sort().join(':') };
  }
  async recoverRevision(auth, { tenantId, siteId, revisionId, expectedPointerVersion }) {
    sameTenant(auth, tenantId); canWrite(auth); [siteId,revisionId].forEach(assertId);
    return this.tx(async q => {
      const site = (await q.query('SELECT * FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2 FOR UPDATE', [tenantId,siteId])).rows[0];
      need(site, 'sketch_site_missing');
      if (Number(site.pointer_version) !== expectedPointerVersion) throw error('sketch_stale_pointer');
      need((await q.query('SELECT 1 FROM sketch_revisions WHERE tenant_id=$1 AND site_id=$2 AND revision_id=$3', [tenantId,siteId,revisionId])).rows[0], 'sketch_revision_missing');
      await q.query('UPDATE sketch_sites SET current_revision_id=$3,pointer_version=pointer_version+1 WHERE tenant_id=$1 AND site_id=$2', [tenantId,siteId,revisionId]);
      await q.query(`INSERT INTO sketch_artifact_events(tenant_id,site_id,revision_id,event_type,event_key,detail)
        VALUES($1,$2,$3,'revision_recovered',$4,$5)`, [tenantId,siteId,revisionId,`recovery:${site.pointer_version}`,JSON.stringify({ from: site.current_revision_id })]);
      return { revisionId, pointerVersion: Number(site.pointer_version)+1 };
    });
  }
  async approveRevision(auth, { tenantId, siteId, revisionId, approvalArtifactId, expectedPointerVersion }) {
    sameTenant(auth, tenantId); need(auth.canApprove === true, 'sketch_approval_forbidden'); [siteId,revisionId,approvalArtifactId].forEach(assertId);
    return this.tx(async q => {
      const site = (await q.query('SELECT * FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2 FOR UPDATE', [tenantId,siteId])).rows[0];
      need(site, 'sketch_site_missing');
      if (Number(site.pointer_version) !== expectedPointerVersion || site.current_revision_id !== revisionId) throw error('sketch_stale_pointer');
      const approval = (await q.query(`SELECT manifest FROM sketch_artifacts WHERE tenant_id=$1 AND site_id=$2
        AND revision_id=$3 AND artifact_id=$4 AND kind='approval_record'`, [tenantId,siteId,revisionId,approvalArtifactId])).rows[0];
      need(approval, 'sketch_approval_missing');
      const binding = validateSketchArtifactManifestV1(approval.manifest).approvalBinding;
      need(binding.actorId === auth.actorId, 'sketch_approval_forbidden');
      const approved = (await q.query(`SELECT manifest_hash FROM sketch_artifacts WHERE tenant_id=$1 AND site_id=$2
        AND revision_id=$3 AND artifact_id=$4`, [tenantId,siteId,revisionId,binding.approvedArtifactId])).rows[0];
      need(approved && approved.manifest_hash === binding.approvedManifestHash, 'sketch_approval_binding');
      await q.query('UPDATE sketch_sites SET approved_revision_id=$3,pointer_version=pointer_version+1 WHERE tenant_id=$1 AND site_id=$2', [tenantId,siteId,revisionId]);
      await q.query(`INSERT INTO sketch_artifact_events(tenant_id,site_id,revision_id,event_type,event_key,detail)
        VALUES($1,$2,$3,'revision_approved',$4,$5)`, [tenantId,siteId,revisionId,`approval:${approvalArtifactId}`,JSON.stringify({ approvalArtifactId })]);
      return { revisionId, approvalArtifactId, pointerVersion: Number(site.pointer_version)+1 };
    });
  }
  async listEvents(auth, { tenantId, siteId }) {
    sameTenant(auth, tenantId); assertId(siteId);
    return (await this.db.query('SELECT * FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 ORDER BY event_id', [tenantId,siteId])).rows;
  }
}
module.exports = { SketchArtifactStore, createMemoryPrivateBlobs };
