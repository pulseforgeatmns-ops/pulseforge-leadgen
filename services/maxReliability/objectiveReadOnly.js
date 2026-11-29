'use strict';

/**
 * MAX-P0-005 PR-B2-R1: genuine PostgreSQL read-only enforcement for objective
 * context and evidence reads.
 *
 * A SQL text filter (regex) is bypassable and is NOT the boundary here. The
 * boundary is the server's own transaction access mode:
 *   - given a pool, the read runs in `BEGIN ISOLATION LEVEL REPEATABLE READ READ
 *     ONLY` on a dedicated connection, so every read sees one snapshot and any
 *     table write, DDL or sequence use is rejected by PostgreSQL itself
 *     (SQLSTATE 25006). Advisory locks are NOT rejected by READ ONLY mode (they
 *     are not data writes), so this boundary does not claim to prevent them; the
 *     callers are the fixed SELECT-only evidence readers;
 *   - given a transaction client (the admission transaction), the read runs
 *     between a savepoint and `SET LOCAL transaction_read_only = on`; rolling
 *     back to the savepoint restores read-write mode for the writes that follow,
 *     and also discards the abort state of any failed read.
 * Nothing the callback does can persist: the pool path always ROLLBACKs and the
 * client path always rolls back to the savepoint.
 */
const READ_ONLY_VIOLATION = 'objective_read_only_unavailable';

function readOnlyError(message, cause) {
  return Object.assign(new Error(message), { code: READ_ONLY_VIOLATION, status: 503, cause });
}

const isPool = (db) => db && typeof db.connect === 'function' && typeof db.release !== 'function';
const isClient = (db) => db && typeof db.query === 'function' && typeof db.release === 'function';

let savepointSeq = 0;

async function runReadOnly(db, work) {
  if (typeof work !== 'function') throw readOnlyError('A read callback is required');
  if (isPool(db)) {
    const client = await db.connect();
    let broken = null; // a terminated backend must not crash the process through an unhandled 'error' event
    const onClientError = (cause) => { broken = cause || new Error('connection terminated'); };
    client.on('error', onClientError);
    try {
      await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      try {
        return await work(client);
      } finally {
        await client.query('ROLLBACK').catch(() => {});
      }
    } finally {
      client.removeListener('error', onClientError);
      client.release(broken || undefined);
    }
  }
  if (isClient(db)) {
    savepointSeq = (savepointSeq + 1) % 1_000_000;
    const name = `objective_read_only_${savepointSeq}`;
    await db.query(`SAVEPOINT ${name}`);
    try {
      await db.query('SET LOCAL transaction_read_only = on');
      const mode = (await db.query('SHOW transaction_read_only')).rows[0].transaction_read_only;
      if (mode !== 'on') throw readOnlyError('PostgreSQL did not enter read-only mode');
      return await work(db);
    } finally {
      // Restores read-write mode and clears any aborted-statement state.
      await db.query(`ROLLBACK TO SAVEPOINT ${name}`).catch(() => {});
      await db.query(`RELEASE SAVEPOINT ${name}`).catch(() => {});
    }
  }
  throw readOnlyError('A PostgreSQL pool or transaction client is required');
}

module.exports = { runReadOnly, READ_ONLY_VIOLATION };
