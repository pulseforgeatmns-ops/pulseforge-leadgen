'use strict';

// Use the same exclusion references as the reader. These locks confer no
// permission to merge candidates or retry a provider operation.
const {historicalLookup,recordKeys,loadOperatorReviews}=require('./scoutHistoricalEligibility');
const {companyOf,profile}=require('./scoutBusinessIdentity');
const {parseNotesPayload}=require('../utils/scoutUnenrichedQueueHygiene');

function profileKeys(facts,writer) {
  if(!facts) return [];
  if(!facts.site) return [['incomplete',facts.organization]];
  // Match compareSites across different precision. At each component,
  // a missing value on either side overlaps a specified value. Two
  // different explicit values must never meet through a shared wildcard.
  // "*" means missing on the review, "+" present only on the review.
  let keys=[['site',facts.building]];
  for(const kind of ['building','floor','occupancy']) {
    const value=facts.site.parts[kind]?.split(' ')[1];
    const choices=writer ? (value ? [value,'+'] : ['*']) : ['*',value || '+'];
    keys=keys.flatMap(key=>choices.map(v=>[...key,v]));
  }
  return keys;
}

function namespace(tenant,refs,sites) {
  const exact=refs.filter(Boolean).map(id=>['ref',String(id)]);
  return [...new Set([...exact,...sites].map(key=>JSON.stringify(['scout-review',String(tenant),...key])))];
}

function reviewKeys(tenant,raw) {
  const sites=[raw,raw.candidate,raw.company,raw.identity]
    .filter(part=>part && typeof part==='object').flatMap(part=>profileKeys(profile(part),true));
  return namespace(tenant,recordKeys(raw),sites);
}

// One deterministic order for every caller. Set a bounded wait even in
// autocommit. Respect a shorter transaction-local budget set by the caller.
function orderedLocks(parameter,shared) {
  return `review_wait AS MATERIALIZED (
    SELECT set_config('lock_timeout', CASE WHEN setting::bigint BETWEEN 1 AND 5000
      THEN setting || 'ms' ELSE '5s' END, true)
    FROM pg_settings WHERE name='lock_timeout'
  ), review_locks AS MATERIALIZED (
    SELECT pg_advisory_xact_lock${shared?'_shared':''}(k)
    FROM (SELECT DISTINCT hashtextextended(v,0) AS k
          FROM unnest(${parameter}::text[]) AS keys(v)) unique_keys
    CROSS JOIN review_wait ORDER BY k
  )`;
}
// Capture the transaction owning the exclusive locks. Subsequent
// pending-row reads and writes require this same transaction ID.
async function lockReview(db,tenant,request) {
  const keys=reviewKeys(tenant,request);
  const {rows:[state]}=await db.query(`WITH ${orderedLocks('$1',false)}
    SELECT CASE WHEN count(*)>0 AND current_setting('transaction_isolation')='read committed'
                THEN pg_current_xact_id()::text END AS xid FROM review_locks`,[keys]);
  return state?.xid ?? null;
}

async function lockPromotion(db,tenant,row,ids) {
  const {lookup,facts}=historicalLookup(companyOf(row),ids.filter(Boolean).map(String));
  const sites=profileKeys(facts,false);
  if(facts) sites.push(['incomplete',facts.organization]);
  const keys=namespace(tenant,lookup,sites);
  // The following check must be a separate READ COMMITTED statement.
  const {rows:[state]}=await db.query(`WITH ${orderedLocks('$1',true)}
    SELECT count(*)::int AS n,current_setting('transaction_isolation') AS isolation FROM review_locks`,[keys]);
  if(!state.n || state.isolation!=='read committed')
    throw Object.assign(Error('Review ordering unavailable'),{code:'scout_queue_review_order'});
}

async function confirmQueue(db,row,slot) {
  // The older fixed-queue schema can predate the operator action store.
  // Where present, cover the approved slot and original discovery references.
  if(!(await db.query("SELECT to_regclass('agent_actions') AS actions")).rows[0].actions) return;
  const ids=[row.id,slot,...recordKeys(parseNotesPayload(row.notes||'','discovery'))];
  await lockPromotion(db,10,row,ids);
  if((await loadOperatorReviews(db)).matches(row,ids))
    throw Object.assign(Error('Pending operator review'),{code:'scout_queue_operator_review'});
}
module.exports={lockReview,reviewKeys,lockPromotion,confirmQueue};
