'use strict';

const path = require('node:path');
const { once } = require('node:events');
const root = process.argv[2];
const action = process.argv[3];
const url = new URL(process.env.DATABASE_URL);
if (url.hostname !== '127.0.0.1' || url.username !== 'pulseforge_runtime') {
  throw Error('Expected disposable restricted database');
}
const pool = require(path.join(root, 'db'));
const { enforceMiraClientState } = require(path.join(root, 'utils/miraClientState'));
const { PHASES, runClientsStartup } = require(path.join(root, 'utils/clientsStartup'));

(async () => {
  const client = await pool.connect();
  try {
    let affected = null;
    let statements = 0;
    pool.query = async (sql, params) => {
      statements++;
      process.send({ attempting: client.processID, params });
      const result = await client.query(sql, params);
      affected = result.rowCount;
      return result;
    };

    if (action === 'phase') {
      const phases = [];
      const logger = { log: (_, event) => phases.push(event), error: (_, event) => phases.push(event) };
      const steps = Object.fromEntries(PHASES.map(phase => [phase, async () => {}]));
      steps.enforceMiraClientState = enforceMiraClientState;
      const complete = await runClientsStartup(steps, logger);
      process.send({ affected, statements, complete, phases });
      return;
    }

    if (action === 'commit' || action === 'rollback') {
      await client.query('BEGIN');
      await enforceMiraClientState();
      const release = once(process, 'message');
      process.send({ held: true, affected });
      await release;
      await client.query(action.toUpperCase());
    } else {
      await enforceMiraClientState();
    }
    process.send({ affected, statements });
  } finally { client.release(); }
})().catch(error => {
  process.send({ error: error.code || error.message });
  process.exitCode = 1;
}).finally(async () => {
  await pool.end();
  process.disconnect();
});
