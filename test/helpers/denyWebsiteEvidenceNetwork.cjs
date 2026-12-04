'use strict';

// Preload for offline website-evidence regressions. Real provider/website network
// stays forbidden; loopback disposable-PostgreSQL harness traffic is permitted.
let attempts = 0;

function deny(name) {
  return function deniedNetworkAttempt() {
    attempts += 1;
    throw new Error(`Unexpected network in offline website-evidence suite: ${name}`);
  };
}

const LOOPBACK_HOSTS = new Set(['127.0.0.1', '::1', '[::1]', 'localhost']);

function isLoopbackHost(host) {
  if (host == null || host === '') return false;
  const normalized = String(host).toLowerCase();
  return LOOPBACK_HOSTS.has(normalized) || normalized === '127.0.0.1' || normalized === '::1';
}

for (const protocol of ['http', 'https']) {
  const transport = require(`node:${protocol}`);
  transport.request = deny(`${protocol}.request`);
  transport.get = deny(`${protocol}.get`);
}

const netConnect = require('node:net').Socket.prototype.connect;
require('node:net').Socket.prototype.connect = function (...args) {
  let host;
  const first = args[0];
  if (typeof first === 'object' && first !== null && !Array.isArray(first)) {
    host = first.host || first.hostname;
  } else if (typeof first === 'number' || (typeof first === 'string' && /^\d+$/.test(first))) {
    host = args[1];
  } else {
    host = first;
  }
  if (!isLoopbackHost(host)) {
    attempts += 1;
    throw new Error('Unexpected network in offline website-evidence suite: net.Socket.connect');
  }
  return netConnect.apply(this, args);
};

require('node:tls').connect = deny('tls.connect');
globalThis.fetch = deny('global.fetch');
require('node:dgram').createSocket = deny('udp');

const dns = require('node:dns');

function literalLookup(address, options) {
  if (!isLoopbackHost(address)) {
    attempts += 1;
    throw new Error('Unexpected network in offline website-evidence suite: dns.lookup');
  }
  const family = address === '::1' || address === '[::1]' ? 6 : 4;
  const resolved = address === 'localhost' ? '127.0.0.1' : address.replace(/^\[|\]$/g, '');
  const value = { address: resolved, family };
  if (options && typeof options === 'object' && options.all) return [value];
  return value;
}

function dnsLookup(address, options, callback) {
  const cb = typeof options === 'function' ? options : callback;
  const opts = typeof options === 'function' ? undefined : options;
  const value = literalLookup(address, opts);
  process.nextTick(() => {
    if (Array.isArray(value)) cb(null, value);
    else cb(null, value.address, value.family);
  });
}

for (const name of ['resolve', 'resolve4', 'resolve6', 'resolveMx', 'resolveTxt', 'reverse']) {
  dns[name] = deny(`dns.${name}`);
  dns.promises[name] = deny(`dns.promises.${name}`);
}
dns.lookup = dnsLookup;
dns.promises.lookup = async (address, options) => literalLookup(address, options);

process.on('exit', () => {
  if (attempts) {
    process.stderr.write(`Offline website-evidence suite blocked ${attempts} unexpected network attempts.\n`);
    process.exitCode = 1;
  }
});

module.exports = { attempts: () => attempts };