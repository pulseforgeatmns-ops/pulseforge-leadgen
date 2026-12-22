'use strict';
// Operator process only. The web process never imports this file or sees the
// owner URL. Passwords are provisioned out of band, never by this program.
const { ROLE, assertRole, inventory, verify, required } = require('./runtime-policy.cjs');
const { installOperations, inspectOperations } = require('./runtime-operations.cjs');
const { catalog } = require('./runtime-catalog.cjs');
const { escapeIdentifier: quote } = require('pg');

function publicBlockers(report) {
  return report.access.filter(a =>
    ['definer','relation','sequence','column','default'].includes(a.kind) ||
    (['schema','database'].includes(a.kind) && a.rights.includes('CREATE'))
  ).map(a => 'PUBLIC access: '+a.kind+' '+a.object);
}

async function provision(db, database, apply = false) {
  await db.query(apply ? 'BEGIN' : 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
  try {
    await db.query("SET LOCAL lock_timeout='3s'");
    const { rows: [target] } = await db.query(`
      SELECT current_database() AS name, oid, datdba=current_user::regrole::oid AS owner,
        EXISTS(SELECT FROM pg_roles WHERE rolname=$1) AS present
      FROM pg_database WHERE datname=current_database()`, [ROLE]);
    if (target.name !== database || !target.owner) throw Error('Wrong target or owner');
    if (!apply) {
      const report = await catalog(db, ROLE);
      const installed = new Set(report.objects.filter(x=>['r','p'].includes(x.relkind)).map(x=>x.relname));
      const plan = {
        database, applied:false, ...(target.present ? {} : {create:ROLE, login:false}),
        catalog:report, missingRequired:required.filter(name=>!installed.has(name)),
        blockers:[],
      };
      // Never disguise an incomplete inspection as an empty grant delta.
      // Retain the catalog even when an installation prerequisite is absent.
      try {
        plan.operationsToInstall = (await inspectOperations(db, ROLE)).missing;
        if (target.present) await assertRole(db);
      } catch (err) {
        if (err.code) throw err;
        plan.blockers.push(err.message);
      }
      Object.assign(plan, await inventory(db,plan.blockers));
      plan.blockers.push(...publicBlockers(report));
      return plan;
    }
    const unsafe = publicBlockers(await catalog(db, ROLE));
    if (unsafe.length) throw Error(unsafe.join(', '));
    if (!target.present) {
      await db.query(`CREATE ROLE ${ROLE} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
        NOINHERIT NOREPLICATION NOBYPASSRLS`);
      await db.query(`COMMENT ON ROLE ${ROLE} IS 'Pulseforge runtime for database ${Number(target.oid)}'`);
    }
    await assertRole(db);
    const before = await inventory(db);
    await installOperations(db,ROLE);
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
    return { database, applied: apply, ...before };
  } catch (err) {
    if (apply) await db.query('ROLLBACK');
    throw err;
  } finally {
    if (!apply) await db.query('ROLLBACK');
  }
}

async function installEmmettMarker(db, database) {
  await db.query('BEGIN');
  try {
    await db.query("SET LOCAL lock_timeout='3s'");
    const { rows: [target] } = await db.query(`
      SELECT current_database() AS name, datdba=current_user::regrole::oid AS owner
      FROM pg_database WHERE datname=current_database()`);
    if (target.name !== database || !target.owner) throw Error('Wrong target or owner');
    await verify(db, false);
    await installOperations(db, ROLE, { emmettMarkerOnly: true });
    await verify(db, false, true);
    await db.query('COMMIT');
  } catch (error) {
    await db.query('ROLLBACK');
    throw error;
  }
}

async function main() {
  const [action, database, ...rest] = process.argv.slice(2);
  if (!['--plan','--apply','--initialize','--install-emmett-marker'].includes(action) || !database || rest.length ||
      process.env.PF_DB_RUNTIME_ROLE || !process.env.DATABASE_URL || process.env.RENDER_SERVICE_ID) {
    throw Error('Use the offline operator environment and name the target database');
  }
  const pool = require('../../db');
  const db = await pool.connect();
  try {
    if (action === '--install-emmett-marker') {
      await installEmmettMarker(db, database);
    } else if (action === '--initialize') {
      const { rowCount } = await db.query(`SELECT FROM pg_database WHERE datname=current_database()
        AND datname=$1 AND datdba=current_user::regrole::oid`, [database]);
      if (!rowCount) throw Error('Wrong initialization target');
      await require('./initialize.cjs').initialize(pool);
    } else {
      const result = await provision(db, database, action === '--apply');
      console.log(JSON.stringify(result,null,2));
      if (result.blockers?.length) process.exitCode = 2;
    }
  } finally { db.release(); await pool.end(); }
}
if (require.main === module) main().catch(e => {
  // Driver or migration errors may contain connection details or SQL values.
  console.error('Database operation failed', e.code || 'precondition');
  process.exitCode = 1;
});
module.exports = { provision, installEmmettMarker };
