'use strict';
// Operator process only. The web process never imports this file or sees the
// owner URL. Passwords are provisioned out of band, never by this program.
const { ROLE, assertRole, inventory, verify } = require('./runtime-policy.cjs');
const { escapeIdentifier: quote } = require('pg');

async function provision(db, database, apply = false) {
  await db.query(apply ? 'BEGIN' : 'BEGIN READ ONLY');
  try {
    await db.query("SET LOCAL lock_timeout='3s'");
    const { rows: [target] } = await db.query(`
      SELECT current_database() AS name, oid, datdba=current_user::regrole::oid AS owner,
        EXISTS(SELECT FROM pg_roles WHERE rolname=$1) AS present
      FROM pg_database WHERE datname=current_database()`, [ROLE]);
    if (target.name !== database || !target.owner) throw Error('Wrong target or owner');
    if (!target.present) {
      if (!apply) return { database, create: ROLE, login: false, ...await inventory(db) };
      await db.query(`CREATE ROLE ${ROLE} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
        NOINHERIT NOREPLICATION NOBYPASSRLS`);
      await db.query(`COMMENT ON ROLE ${ROLE} IS 'Pulseforge runtime for database ${Number(target.oid)}'`);
    }
    await assertRole(db);
    const before = await inventory(db);
    if (apply) {
      await db.query(`GRANT CONNECT ON DATABASE ${quote(database)} TO ${ROLE}`);
      await db.query(`GRANT USAGE ON SCHEMA public TO ${ROLE}`);
      for (const { type, name, rights } of before.changes) {
        // Function signatures are constants in runtime-policy.cjs. Relation
        // names (including owned sequences) are escaped catalog identifiers.
        const targetName = type === 'FUNCTION' ? name : quote(name);
        await db.query(`GRANT ${rights.join(', ')} ON ${type} public.${targetName} TO ${ROLE}`);
      }
      await verify(db, false);
      await db.query('COMMIT');
    }
    return { database, applied: apply, ...before };
  } catch (err) {
    if (apply) await db.query('ROLLBACK');
    throw err;
  } finally {
    if (!apply) await db.query('ROLLBACK');
  }
}

async function main() {
  const [action, database, ...rest] = process.argv.slice(2);
  if (!['--plan','--apply','--initialize'].includes(action) || !database || rest.length ||
      process.env.PF_DB_RUNTIME_ROLE || !process.env.DATABASE_URL || process.env.RENDER_SERVICE_ID) {
    throw Error('Use the offline operator environment and name the target database');
  }
  const pool = require('../../db');
  const db = await pool.connect();
  try {
    if (action === '--initialize') {
      const { rowCount } = await db.query(`SELECT FROM pg_database WHERE datname=current_database()
        AND datname=$1 AND datdba=current_user::regrole::oid`, [database]);
      if (!rowCount) throw Error('Wrong initialization target');
      await require('./initialize.cjs').initialize(pool);
    } else console.log(JSON.stringify(await provision(db, database, action === '--apply'), null, 2));
  } finally { db.release(); await pool.end(); }
}
if (require.main === module) main().catch(e => {
  // Driver or migration errors may contain connection details or SQL values.
  console.error('Database operation failed', e.code || 'precondition');
  process.exitCode = 1;
});
module.exports = { provision };
