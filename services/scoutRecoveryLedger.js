'use strict';

const queueBudgetScope = 'scout_p0_queue_v1';
const autonomousBudgetScope = 'scout_p0_autonomous_v1';
const contactProviders = ['hunter', 'bouncer'];
const baseRequests = 5;
const maximumExtra = Object.freeze({hunter:3,bouncer:1});
const maximumCumulativeMicros = 2000000;

// Counts come from both existing ledgers. A mission can increase the ceiling
// it is allowed to use, but cannot mint a fresh counter or carry unused authority.
function contactCeiling(provider, reviewed) {
  return baseRequests + (reviewed?.version === 2 ? reviewed.successorBudget.extraLifetimeRequests[provider] : 0);
}

async function readLedger(db, {provider=null,day=null,authority=null} = {}) {
  const {rows:[row]} = await db.query(`SELECT
    count(*) FILTER(WHERE provider='hunter')::int AS hunter,
    count(*) FILTER(WHERE provider='bouncer')::int AS bouncer,
    count(*) FILTER(WHERE provider=$1 AND usage->>'day'=$2)::int AS today,
    count(*) FILTER(WHERE provider=$1 AND usage->>'authority'=$3)::int AS granted,
    count(*) FILTER(WHERE provider='bouncer' AND usage->>'authority'=$3)::int AS verification_granted,
    count(*) FILTER(WHERE provider='bouncer' AND usage->>'day'=$2)::int AS verification_today,
    count(*) FILTER(WHERE status IS DISTINCT FROM 'ok' OR provider IS NULL OR
      (usage->>'budgetScope'=$5 AND provider NOT IN ('hunter','bouncer')) OR
      (usage->>'budgetScope'=$6 AND provider NOT IN ('hunter','bouncer','google_places')) OR
      reserved_usd IS NULL OR reserved_usd<=0 OR reserved_usd>0.20 OR
      estimated_usd>reserved_usd OR (usage->>'day') IS NULL)::int AS blocked,
    coalesce(sum(reserved_usd) FILTER(WHERE usage->>'authority'=$3),0)*1000000 AS spent,
    coalesce(sum(reserved_usd) FILTER(WHERE usage->>'day'=$2),0)*1000000 AS daily,
    coalesce(sum(reserved_usd),0)*1000000 AS cumulative
    FROM api_usage_events WHERE tenant_id=10 AND usage->>'budgetScope'=ANY($4::text[])`,
  [provider,day,authority,[queueBudgetScope,autonomousBudgetScope],queueBudgetScope,autonomousBudgetScope]);
  return row;
}

module.exports = {queueBudgetScope,autonomousBudgetScope,contactProviders,baseRequests,
  maximumExtra,maximumCumulativeMicros,contactCeiling,readLedger};
