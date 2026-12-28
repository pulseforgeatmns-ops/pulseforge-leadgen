'use strict';
const assert = require('node:assert/strict');

// Keep the isolated policy fixtures independent of PostgreSQL. Actual locking,
// rollback and concurrency are asserted separately in databaseRuntimePostgres.
module.exports = function promotionPool(record, db) {
  let active=false;
  return { connect: async () => ({
    on() {}, removeListener() {}, release() { assert.equal(active,false); },
    async query(sql,params) {
      if (sql==='BEGIN') { assert.equal(active,false); active=true; }
      if (sql==='COMMIT' || sql==='ROLLBACK') { assert.equal(active,true); active=false; }
      if (/^BEGIN$|^COMMIT$|^ROLLBACK$|pg_advisory_unlock/.test(sql)) return {rows:[]};
      if (/pg_try_advisory_lock/.test(sql)) return {rows:[{ok:true}]};
      if (/SELECT \* FROM scout_unenriched/.test(sql)) {
        assert.equal(active,sql.includes('FOR UPDATE'));
        return {rows:[record]};
      }
      if (/bound_domain|SELECT pg_advisory_xact_lock|AS matching_email/.test(sql)) return {rows:[]};
      if (/INSERT INTO prospects|UPDATE scout_unenriched|SELECT p.id FROM prospects p JOIN companies c/.test(sql)) assert.ok(active);
      if (/SELECT p.id FROM prospects p JOIN companies c/.test(sql)) return {rowCount:1,rows:[{id:params[0]}]};
      return db.query(sql,params);
    },
  }) };
};
