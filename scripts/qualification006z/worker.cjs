'use strict';
const { once } = require('node:events');
const path = require('node:path');
const root = process.argv[2];
const mode = process.argv[3];
const pool = require(path.join(root, 'db'));
const original = pool.query;
let writes = 0;
let blocked = false;

const barrier = async () => {
  blocked = true;
  const proceed = once(process, 'message');
  process.send({ barrier: true });
  await proceed;
};

pool.query = function (sql, ...values) {
  const result = original.call(this, sql, ...values);
  if (typeof sql !== 'string' || !result?.then) return result;
  return result.then(async response => {
    if (!blocked && (
      (['discovery-race','boot-race'].includes(mode) && /SELECT COUNT\(\*\).*FROM discovery_profiles/.test(sql))
      || (mode === 'priority-race' && /SELECT \* FROM command_deck_domain_priority/.test(sql))
    )) await barrier();
    if (/^\s*INSERT INTO (discovery_profiles|command_deck_domain_priority)\b/.test(sql)) {
      writes++;
      if (writes === Number(process.argv[4])) process.exit(86);
    }
    return response;
  });
};

(async () => {
  if (mode === 'boot-race') {
    if (new URL(process.env.DATABASE_URL).hostname !== '127.0.0.1') throw Error('Expected loopback fixture');
    await require(path.join(root, 'utils/runtimeSchema')).prepareRuntime(pool);
    const runtime = require(path.join(root, 'utils/missionRuntime'));
    await runtime.getMissionEngine();
    process.send({ writes, persistence: runtime.getMissionPersistenceStatus() });
  } else if (mode.startsWith('discovery')) {
    const store = require(path.join(root, 'packages/capabilities/discovery/PostgresDiscoveryProfileStore'))
      .createPostgresDiscoveryProfileStore(pool);
    const result = await store.seedIfEmpty();
    process.send({ result, writes, visible: await Promise.all([10, 1].map(async clientId =>
      (await store.list({ tenantId: clientId, clientId })).map(row => row.id).sort())) });
  } else {
    const priority = require(path.join(root, 'services/commandDeckPriority'));
    const { composeSpatialOverview } = require(path.join(root, 'packages/max/commandDeck/sections/SpatialOverview'));
    const tenantId = process.argv[5] || '10';
    const pendingRecommendations = mode === 'priority-band'
      ? [{ id: 'fixture-rec', status: 'pending', title: 'Review fixture', summary: 'Synthetic evidence' }] : [];
    const reconciliations = [];
    await composeSpatialOverview({
      pendingRecommendations,
      reconcilePriority: async ({ domainId, computed, reason, evidenceRefs }) => {
        const result = await priority.reconcileDomainPriority({
          tenantId, domainId, computedPriority: computed, reason, evidenceRefs,
        });
        reconciliations.push({ domainId, computed, reason, evidenceRefs, result });
        return result;
      },
    });
    process.send({ reconciliations, writes });
  }
})().catch(error => {
  process.send({ error: error.code || error.message, writes });
  process.exitCode = 1;
}).finally(async () => {
  await pool.end();
  process.disconnect();
});
