'use strict';

// Optional standalone entry point. No repository application imports it.
// A separately provisioned bootstrap module must return {tls, pool,
// fingerprints, sessionAuthority, logger}; it owns credential acquisition.
const path = require('node:path');
const net = require('node:net');
const { createGatewayServer } = require('./server');

async function start({ env = process.env, load = require } = {}) {
  if (env.LW_GATEWAY_ENABLED !== 'true' || !env.LW_GATEWAY_BOOTSTRAP_MODULE
    || !env.LW_GATEWAY_BIND_HOST || !env.LW_GATEWAY_BIND_PORT)
    throw new Error('gateway_configuration_incomplete');
  const host = env.LW_GATEWAY_BIND_HOST;
  const port = Number(env.LW_GATEWAY_BIND_PORT);
  const octets = net.isIP(host) === 4 ? host.split('.').map(Number) : null;
  const privateHost = octets && (octets[0] === 127 || octets[0] === 10
    || (octets[0] === 172 && octets[1] >= 16 && octets[1] <= 31)
    || (octets[0] === 192 && octets[1] === 168));
  if (!(privateHost || host === '::1'
    || (net.isIP(host) === 6 && /^f[cd]/i.test(host)))
    || !Number.isInteger(port)
    || port < 1 || port > 65535) throw new Error('gateway_bind_not_internal');
  const bootstrap = load(path.resolve(env.LW_GATEWAY_BOOTSTRAP_MODULE));
  if (typeof bootstrap.createGatewayDependencies !== 'function')
    throw new Error('gateway_bootstrap_contract_missing');
  const dependencies = await bootstrap.createGatewayDependencies();
  const server = createGatewayServer({ ...dependencies, enabled: true });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, resolve);
  });
  return server;
}
if (require.main === module) {
  start().catch(() => {
    // Startup failure never prints environment variables or credentials.
    process.stderr.write('governed_draft_gateway_startup_refused\n');
    process.exitCode = 1;
  });
}
module.exports = { start };
