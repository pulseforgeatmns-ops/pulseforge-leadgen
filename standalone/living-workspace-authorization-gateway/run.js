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
  const renderPrivateBind = host === '0.0.0.0'
    && env.RENDER_SERVICE_TYPE === 'pserv'
    && env.LW_GATEWAY_PRIVATE_SERVICE === 'true';
  if (!(privateHost || host === '::1' || renderPrivateBind
    || (net.isIP(host) === 6 && /^f[cd]/i.test(host)))
    || !Number.isInteger(port)
    || port < 1 || port > 65535) throw new Error('gateway_bind_not_internal');
  const bootstrap = load(path.resolve(env.LW_GATEWAY_BOOTSTRAP_MODULE));
  if (typeof bootstrap.createGatewayDependencies !== 'function')
    throw new Error('gateway_bootstrap_contract_missing');
  const dependencies = await bootstrap.createGatewayDependencies();
  let cleaned = false;
  const closePool = async () => {
    if (cleaned) return;
    cleaned = true;
    await dependencies.pool?.end?.();
  };
  try {
    const server = createGatewayServer({ ...dependencies, enabled: true });
    server.once('close', () => { void closePool().catch(() => {}); });
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(port, host, resolve);
    });
    return server;
  } catch (error) {
    await closePool().catch(() => {});
    throw error;
  }
}
if (require.main === module) {
  start().then(server => {
    const shutdown = () => server.close();
    process.once('SIGTERM', shutdown);
    process.once('SIGINT', shutdown);
  }).catch(() => {
    // Startup failure never prints environment variables or credentials.
    process.stderr.write('governed_draft_gateway_startup_refused\n');
    process.exitCode = 1;
  });
}
module.exports = { start };
