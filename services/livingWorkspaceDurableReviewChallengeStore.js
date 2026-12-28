'use strict';

// Inactive application-side persistence boundary for the 004O challenge.
// Only an isolated lw_challenge_runtime pool may be injected. This store has
// no governed draft, gateway, signing, provider or outbound dependency.
const { validScope } = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

const HEX48=/^[a-f0-9]{48}$/;
const HEX64=/^[a-f0-9]{64}$/;
const positive=value=>/^[1-9]\d*$/.test(String(value||''))
  && Number.isSafeInteger(Number(value));
const outcomeSet=new Set(['control_confirmed','control_refused','expired',
  'issuer_refused','gateway_refused','gateway_uncertain','gateway_committed']);
const invalidationSet=new Set(['invalidated_session','invalidated_tenant',
  'invalidated_authority']);

function createDurableReviewChallengeStore({pool}={}) {
  if (!pool?.connect || !Number.isInteger(pool.options?.connectionTimeoutMillis)
    || pool.options.connectionTimeoutMillis<1 || pool.options.connectionTimeoutMillis>5000)
    throw new Error('challenge_store_bounded_pool_required');
  async function transaction(fn) {
    const db=await pool.connect();let open=false;
    try {
      await db.query('BEGIN ISOLATION LEVEL READ COMMITTED');open=true;
      await db.query("SET LOCAL lock_timeout='5s'");
      await db.query("SET LOCAL statement_timeout='10s'");
      await db.query("SET LOCAL transaction_timeout='15s'");
      const role=(await db.query('SELECT current_user AS role')).rows[0]?.role;
      if(role!=='lw_challenge_runtime')throw new Error('challenge_role_mismatch');
      const result=await fn(db);
      await db.query('COMMIT');open=false;
      return result;
    }catch(error){
      if(open){try{await db.query('ROLLBACK');}catch{}}
      throw error;
    }finally{db.release();}
  }
  async function put(challengeId,record){
    const s=record?.scope;
    if(!HEX48.test(challengeId)||record?.challengeId!==challengeId
      || !HEX64.test(record.sessionHash)||!HEX64.test(record.csrfDigest)
      || !positive(record.actorId)||!positive(record.tenantId)
      || !['admin','manager'].includes(record.role)
      || !validScope('submitContentReview',s)
      || !Number.isSafeInteger(record.issuedAt)
      || !Number.isSafeInteger(record.expiresAt)
      || record.expiresAt-record.issuedAt!==300000)
      throw new Error('challenge_record_invalid');
    return transaction(async db=>{
      await db.query(`INSERT INTO living_workspace_review_challenges
        (tenant_id,challenge_id,actor_id,session_binding_digest,actor_role,
          artifact_id,revision_id,content_digest,recipient_ref,
          recipient_evidence_version,recipient_evidence_digest,csrf_digest,
          review_request_key,created_at,expires_at,audit_correlation_id)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::uuid,$10,$11,$12,$13,$14,$15,$16)`,
      [Number(record.tenantId),challengeId,Number(record.actorId),
        record.sessionHash,record.role,s.artifactId,s.revisionId,
        s.contentDigest,s.recipientRef,s.recipientEvidenceVersion,
        s.recipientEvidenceDigest,record.csrfDigest,s.idempotencyKey,
        new Date(record.issuedAt).toISOString(),
        new Date(record.expiresAt).toISOString(),challengeId]);
    });
  }
  async function take(challengeId){
    if(!HEX48.test(challengeId))return null;
    return transaction(async db=>{
      const row=(await db.query(`UPDATE living_workspace_review_challenges
        SET consumed_at=clock_timestamp(),outcome='consumed_pending'
        WHERE challenge_id=$1 AND consumed_at IS NULL RETURNING *`,
      [challengeId])).rows[0];
      if(!row)return null;
      const scope={artifactId:row.artifact_id,missionRef:null,
        revisionId:row.revision_id,contentDigest:row.content_digest,
        recipientRef:row.recipient_ref,
        recipientEvidenceVersion:row.recipient_evidence_version,
        recipientEvidenceDigest:row.recipient_evidence_digest,
        pageLimit:null,pageBefore:null,idempotencyKey:row.review_request_key};
      if(!validScope('submitContentReview',scope))throw new Error('challenge_stored_binding_invalid');
      return Object.freeze({challengeId:row.challenge_id,
        sessionHash:row.session_binding_digest,actorId:String(row.actor_id),
        tenantId:String(row.tenant_id),role:row.actor_role,
        scope:Object.freeze(scope),csrfDigest:row.csrf_digest,
        issuedAt:new Date(row.created_at).getTime(),
        expiresAt:new Date(row.expires_at).getTime()});
    });
  }
  async function finalize(challengeId,outcome){
    if(!HEX48.test(challengeId)||!outcomeSet.has(outcome))
      throw new Error('challenge_outcome_invalid');
    return transaction(async db=>{
      const updated=await db.query(`UPDATE living_workspace_review_challenges
        SET outcome=$2 WHERE challenge_id=$1
        AND outcome IN ('consumed_pending','control_confirmed')
        RETURNING challenge_id`,[challengeId,outcome]);
      if(updated.rowCount!==1)throw new Error('challenge_outcome_unavailable');
    });
  }
  async function invalidateSession({sessionHash,tenantId,actorId,reason}){
    if(!HEX64.test(sessionHash)||!positive(tenantId)||!positive(actorId)
      ||!invalidationSet.has(reason))throw new Error('challenge_invalidation_invalid');
    return transaction(async db=>{
      const updated=await db.query(`UPDATE living_workspace_review_challenges
        SET consumed_at=clock_timestamp(),outcome=$4
        WHERE tenant_id=$1 AND actor_id=$2 AND session_binding_digest=$3
          AND consumed_at IS NULL`,
      [Number(tenantId),Number(actorId),sessionHash,reason]);
      return updated.rowCount;
    });
  }
  async function invalidateActor({actorId,reason='invalidated_authority'}){
    if(!positive(actorId)||reason!=='invalidated_authority')
      throw new Error('challenge_invalidation_invalid');
    return transaction(async db=>{
      const updated=await db.query(`UPDATE living_workspace_review_challenges
        SET consumed_at=clock_timestamp(),outcome='invalidated_authority'
        WHERE actor_id=$1 AND consumed_at IS NULL`,[Number(actorId)]);
      return updated.rowCount;
    });
  }
  return Object.freeze({put,take,finalize,invalidateSession,invalidateActor});
}
module.exports=Object.freeze({createDurableReviewChallengeStore});
