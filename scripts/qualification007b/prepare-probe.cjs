'use strict';

const assert = require('node:assert/strict');
const { installEmmettMarker } = require('./C/scripts/database/runtime-role.cjs');
const { verifyRuntime } = require('./C/scripts/database/runtime-policy.cjs');

module.exports = async ({owner,runtime,config,read}) => {
  const writer = await owner.connect();
  try { await installEmmettMarker(writer,'runtime_fixture'); }
  finally { writer.release(); }
  config.PF_PREPARED_RUNTIME_SCHEMA='1';
  await verifyRuntime(runtime,config);
  assert.equal((await read("SELECT count(*)::int n FROM pg_tables WHERE schemaname='public'"))[0].n,181);
};
