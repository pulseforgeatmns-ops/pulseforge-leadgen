'use strict';

// Pending actions have a narrower identity than exclusion evidence.
// A location with missing precision can veto work without being the
// same review request as every suite in that building.
const {createHash}=require('node:crypto');
const {profile}=require('./scoutBusinessIdentity');
const {compareSites}=require('./scoutPremises');
const {hash,transaction}=require('./scoutBoundedAcquisitionBudget');
const {lockReview}=require('./scoutReviewOrdering');
const {recordKeys}=require('./scoutHistoricalEligibility');

const {unconfirmed,reviewIdentity,placeReference}=require('./scoutReviewReferences');

function facilityKey(tenant,raw) {
  const facts=profile(raw);
  if(!facts) throw unconfirmed();
  const site=facts.site;
  // Unparsed places are deliberately opaque. Preserve their observation
  // for review, never infer that it is a particular numbered location.
  const premises=site ? [site.key,site.extension] :
    ['unresolved',String(raw.location || raw.address || '').trim(),raw.queueId ?? null];
  return hash(['scout-facility-review',String(tenant),facts.organization,premises]);
}

function providerKey(tenant,raw) {
  if(raw.reviewTicketKey) return raw.reviewTicketKey;
  const legacy=createHash('sha256').update(String(tenant)+':'+String(raw.domain||'').toLowerCase()).digest('hex');
  return raw.candidateKey===legacy || raw.candidateKey===facilityKey(tenant,raw) ? null : raw.candidateKey;
}

function sameRequest(tenant,saved,request) {
  if(!saved || !saved.candidateKey) return false;
  const left=profile(saved),right=profile(request);
  if(!left?.site || !right?.site) {
    // Only an exact repeat can stand in for unresolved or key-only work.
    return saved.candidateKey===request.candidateKey &&
      left?.organization===right?.organization &&
      ['company','domain','location','queueId','identity','candidate'].every(k=>
        hash(saved[k]??null)===hash(request[k]??null));
  }
  if(left.organization!==right.organization || compareSites(left.site,right.site)!=='same') return false;
  const a=providerKey(tenant,saved),b=providerKey(tenant,request);
  // Do not unite different provider identities through site coincidence.
  const x=placeReference(saved),y=placeReference(request);
  if((a && b && a!==b) || (x && y && x!==y)) return false;
  // Do not attach a key-only provider observation to a digest-only one
  // by profile coincidence. At least one common provider axis is needed.
  return !(a || x) || !(b || y) || !!(a && b) || !!(x && y);
}

// pg accepts both pool.query and queries on a checked-out client. A pool
// needs one checkout. On a borrowed client a transaction might already be
// active. A transaction ID assigned by one statement survives to the next
// only inside that transaction. Never BEGIN over an existing transaction.
async function withWriter(db,write) {
  if(!db?.query) throw unconfirmed();
  if(typeof db.connect==='function' && !db.processID && !db.release)
    return transaction(db,write);
  if(db.processID) {
    const {rows:[before]}=await db.query('SELECT pg_current_xact_id()::text AS xid');
    const {rows:[now]}=await db.query('SELECT pg_current_xact_id_if_assigned()::text AS xid');
    if(!before?.xid || !now) throw unconfirmed();
    if(now.xid===null) {
      // The client is idle. Own only this transaction, never its checkout.
      await db.query('BEGIN');
      try {
        const result=await write(db);
        await db.query('COMMIT');
        return result;
      } catch(error) {
        await db.query('ROLLBACK');
        throw error;
      }
    }
    if(now.xid!==before.xid) throw unconfirmed();
  }
  // A query-only transaction facade must also prove lock ownership in SQL.
  return write(db);
}

function confirmed(rows,created) {
  if(rows.length!==1 || !rows[0].id) throw unconfirmed();
  return {created,actionId:rows[0].id};
}

async function persist(db,tenant,packet,type) {
  if(!packet?.candidateKey || !Number.isSafeInteger(Number(tenant)) || Number(tenant)<=0 ||
      String(tenant)!==String(Number(tenant)) ||
      (packet.tenantId!=null && String(packet.tenantId)!==String(tenant))) throw unconfirmed();
  const observed=reviewIdentity(tenant,packet);
  const request={...packet,actionType:type};
  if(observed.identity) request.identity={...packet.identity,...observed.identity};
  return withWriter(db,async client=>{
    const xid=await lockReview(client,tenant,request);
    // A separate READ COMMITTED statement takes a fresh snapshot after
    // the wait, even if the preceding owner rolled back. Do not lock all
    // tenant rows. Only the exact prior action is pinned below.
    const params=[tenant,type,xid];
    const scope="client_id=$1 AND action_type=$2 AND status='pending' AND pg_current_xact_id_if_assigned()::text=$3";
    const {rows}=await client.query('SELECT id,payload FROM agent_actions WHERE '+scope,params);
    const matches=rows.filter(row=>sameRequest(tenant,row.payload,request));
    if(matches.length>1) throw unconfirmed();
    if(matches.length===1) {
      const [{id,payload}]=matches;
      if(!id) throw unconfirmed();
      const where=scope+' AND id=$4 AND payload=$5::jsonb';
      const identity=[...params,id,JSON.stringify(payload)];
      // A facility can be held before its ticket arrives. Retain its
      // original payload and add the stable reference for future exclusions.
      const additions={};
      if(profile(request)?.site) {
        const ticket=providerKey(tenant,request);
        if(ticket && !providerKey(tenant,payload)) additions.reviewTicketKey=ticket;
        const place=placeReference(request);
        if(place && !placeReference(payload)) additions.identity={...payload.identity,place};
        // A second queue ID or historical digest must remain a veto even
        // if a later observation has changed all its business attributes.
        const saved=new Set(recordKeys({...payload,...additions}));
        const missing=recordKeys(request).filter(k=>k!==request.candidateKey && !saved.has(k));
        if(missing.length) additions.reviewReferences=[...new Set([...(payload.reviewReferences||[]),...missing])];
      }
      if(Object.keys(additions).length) {
        const updated=await client.query('UPDATE agent_actions SET payload=payload || $6::jsonb WHERE '+where+
          ' RETURNING CASE WHEN payload=($5::jsonb || $6::jsonb) AND status=\'pending\' THEN id END AS id',
          [...identity,JSON.stringify(additions)]);
        return confirmed(updated.rows,false);
      }
      const existing=await client.query('SELECT id FROM agent_actions WHERE '+where+' FOR UPDATE',identity);
      return confirmed(existing.rows,false);
    }
    const title='Scout AO review: '+(packet.company || packet.domain || 'candidate');
    const reason=packet.unresolvedQuestion || 'Autonomous Scout evidence exhausted; acquisition judgment required.';
    const inserted=await client.query(`
      INSERT INTO agent_actions (created_by, action_type, title, description, payload, status, client_id)
      SELECT 'scout',$2,$4,$5,$6::jsonb,'pending',$1
      WHERE pg_current_xact_id_if_assigned()::text=$3
      RETURNING CASE WHEN client_id=$1 AND action_type=$2 AND status='pending' AND payload=$6::jsonb
                     THEN id END AS id`,[...params,title,reason,JSON.stringify(request)]);
    return confirmed(inserted.rows,true);
  });
}
module.exports={facilityKey,persist,unconfirmed};
