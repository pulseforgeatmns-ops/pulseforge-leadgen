'use strict';

// Set only after the new application pool passed a live privilege check.
// A flag alone never authorizes skipping schema initialization.
let checkedPool;
async function prepareRuntime(pool) {
  await require('../scripts/database/runtime-policy.cjs').verifyRuntime(pool);
  checkedPool = pool;
}

function managedSchema() { return Boolean(checkedPool); }
function assertReady(pool) {
  if (!pool || checkedPool !== pool) throw Error('Use the restricted database entrypoint');
}
module.exports = { prepareRuntime, managedSchema, assertReady };
