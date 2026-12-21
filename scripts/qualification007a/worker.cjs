'use strict';
const { once } = require('node:events');
const path = require('node:path');
const root = process.argv[2];
const mode = process.argv[3];
const pool = require(path.join(root, 'db'));
const { Client } = require('node:module').createRequire(path.join(root,'package.json'))('pg');
const original = Client.prototype.query;
let insertCount = 0;
const cut = Number(process.argv[4]);
let writes = 0;
let blocked = false;

const barrier = async () => {
  blocked = true;
  const proceed = once(process, 'message');
  process.send({ barrier: true });
  await proceed;
};

Client.prototype.query = function (sql, ...values) {
  const text = typeof sql === 'string' ? sql : sql.text;
  const client = this;
  const handle = async result => {
    if (/^\s*INSERT INTO (discovery_profiles|command_deck_domain_priority)\b/.test(text)) {
      if (result.rowCount) writes++;
      if (++insertCount === cut) process.exit(86);
      if (mode.endsWith('-hold') && !blocked) await barrier();
    }
    if (mode === 'discovery-lost-ack' && text === 'COMMIT') throw Error('synthetic lost acknowledgement');
    return result;
  };
  if (mode === 'discovery-insert-failure' && insertCount === 2 && /^\s*INSERT INTO discovery_profiles/.test(text)) {
    return original.call(client, 'SELECT 1/0');
  }
  if (mode.endsWith('-contender') && !blocked &&
    (/pg_advisory_xact_lock/.test(text) || /^\s*INSERT INTO command_deck_domain_priority/.test(text))) {
    blocked = true;
    process.send({ waiting: client.processID });
  }
  if (typeof values.at(-1) === 'function') {
    const callback = values.pop();
    return original.call(client, sql, ...values, (error, result) => {
      if (error) callback(error);
      else handle(result).then(value=>callback(null,value), callback);
    });
  }
  return original.call(client, sql, ...values).then(handle);
};

(async () => {
  if (mode.startsWith('boot-')) {
    if (new URL(process.env.DATABASE_URL).hostname !== '127.0.0.1') throw Error('Expected loopback fixture');
    await require(path.join(root, 'utils/runtimeSchema')).prepareRuntime(pool);
    const runtime = require(path.join(root, 'utils/missionRuntime'));
    const { PostgresDiscoveryProfileStore } = require(path.join(root,
      'packages/capabilities/discovery/PostgresDiscoveryProfileStore'));
    const seedMethod = PostgresDiscoveryProfileStore.prototype.seedIfEmpty;
    let seeded, visibility;
    PostgresDiscoveryProfileStore.prototype.seedIfEmpty = async function (...args) {
      const result = await seedMethod.apply(this,args);
      seeded = result.seeded;
      visibility = await Promise.all([10,1].map(async clientId=>
        (await this.list({tenantId:clientId,clientId})).map(profile=>profile.id).sort()));
      return result;
    };
    await runtime.getMissionEngine();
    process.send({ writes, seeded, visibility, persistence: runtime.getMissionPersistenceStatus() });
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
    const pendingRecommendations = (mode.includes('band') || mode.includes('urgent'))
      ? [{ id: 'fixture-rec', status: 'pending', title: 'Review fixture', summary: 'Synthetic evidence', requiresOperatorDecision: mode.includes('urgent') }] : [];
    const writer = mode.endsWith('-hold') ? await pool.connect() : null;
    if (writer) {
      await writer.query('BEGIN');
      pool.query = writer.query.bind(writer);
    }
    const reconciliations = [];
    try {
      await composeSpatialOverview({
      pendingRecommendations,
      reconcilePriority: async ({ domainId, computed, reason, evidenceRefs }) => {
        const result = await priority.reconcileDomainPriority({
          tenantId, domainId, computedPriority: computed, reason, evidenceRefs,
          stored: mode.includes('band') || mode.includes('urgent')
            ? new Map([[domainId,{priorityState:'normal'}]]) : undefined,
        });
        reconciliations.push({ domainId, computed, reason, evidenceRefs, result });
        return result;
      },
    });
      if (writer) await writer.query('COMMIT');
    } finally {
      if (writer) writer.release();
    }
    process.send({ reconciliations, writes });
  }
})().catch(error => {
  process.send({ error: error.code || error.message, writes });
  process.exitCode = 1;
}).finally(async () => {
  await pool.end();
  process.disconnect();
});
