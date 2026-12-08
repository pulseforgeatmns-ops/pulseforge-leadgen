'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-001 — outbound network guard for official-page retrieval.
 *
 * Two layers, both applied BEFORE bytes are exchanged with a destination:
 *   1. syntactic: IP literals, internal hostnames, credentials and non-default ports are refused;
 *   2. connect-time: every resolved address is checked, so a public-looking name that resolves
 *      (or is rebound) to a private/loopback/link-local/metadata address is refused at connect.
 */

const dns = require('node:dns');
const net = require('node:net');
const https = require('node:https');

const INTERNAL_SUFFIXES = ['.localhost', '.local', '.internal', '.lan', '.home', '.corp', '.intranet', '.localdomain'];

function ipv4ToInt(ip) {
  return ip.split('.').reduce((n, part) => (n * 256) + Number(part), 0);
}

const V4_BLOCKS = [
  ['0.0.0.0', 8], ['10.0.0.0', 8], ['100.64.0.0', 10], ['127.0.0.0', 8], ['169.254.0.0', 16],
  ['172.16.0.0', 12], ['192.0.0.0', 24], ['192.0.2.0', 24], ['192.88.99.0', 24], ['192.168.0.0', 16],
  ['198.18.0.0', 15], ['198.51.100.0', 24], ['203.0.113.0', 24], ['224.0.0.0', 4], ['240.0.0.0', 4],
].map(([base, bits]) => [ipv4ToInt(base), bits]);

function v4Private(ip) {
  const n = ipv4ToInt(ip);
  return V4_BLOCKS.some(([base, bits]) => {
    const mask = bits === 0 ? 0 : (0xFFFFFFFF << (32 - bits)) >>> 0;
    return ((n >>> 0) & mask) === ((base >>> 0) & mask);
  });
}

/** True for any address a public-web retrieval must never reach. Unknown/invalid → private (fail closed). */
function isPrivateAddress(address) {
  const ip = String(address || '').trim().replace(/^\[|\]$/g, '').split('%')[0];
  const family = net.isIP(ip);
  if (family === 4) return v4Private(ip);
  if (family !== 6) return true;
  const lower = ip.toLowerCase();
  const mapped = lower.match(/^(?:0{0,4}:){0,5}ffff:(\d+\.\d+\.\d+\.\d+)$/) || lower.match(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/);
  if (mapped) return v4Private(mapped[1]);
  const hextets = lower.split(':');
  const first = parseInt(hextets[0] || '0', 16);
  if (lower === '::' || lower === '::1') return true;
  if ((first & 0xFE00) === 0xFC00) return true; // fc00::/7 unique local
  if ((first & 0xFFC0) === 0xFE80) return true; // fe80::/10 link-local
  if ((first & 0xFF00) === 0xFF00) return true; // multicast
  if (lower.startsWith('64:ff9b:') || lower.startsWith('2001:db8:') || lower.startsWith('2002:')) return true; // NAT64, documentation, 6to4
  return false;
}

/** Syntactic refusal of a hostname, before any DNS. Returns a reason or null. */
function forbiddenHostReason(hostname) {
  const host = String(hostname || '').toLowerCase().replace(/\.$/, '');
  if (!host) return 'host_missing';
  if (net.isIP(host.replace(/^\[|\]$/g, '')) || /^\[.*\]$/.test(host) || /^\d+$/.test(host) || /^0x[0-9a-f]+$/i.test(host)) {
    return 'ip_literal_forbidden';
  }
  if (host === 'localhost' || INTERNAL_SUFFIXES.some((s) => host.endsWith(s))) return 'internal_hostname_forbidden';
  if (!host.includes('.')) return 'internal_hostname_forbidden';
  return null;
}

/** Full URL check: https only, no credentials, default port, public-looking host. */
function forbiddenUrlReason(url) {
  let parsed;
  try { parsed = new URL(url); } catch { return 'official_url_invalid'; }
  if (parsed.protocol !== 'https:') return 'official_url_not_https';
  if (parsed.username || parsed.password) return 'url_credentials_forbidden';
  if (parsed.port && parsed.port !== '443') return 'url_port_forbidden';
  return forbiddenHostReason(parsed.hostname);
}

/** dns.lookup replacement that refuses private destinations at connect time. `resolver` is injectable for tests. */
function createSafeLookup(resolver = dns.lookup) {
  return function safeLookup(hostname, options, callback) {
    const opts = typeof options === 'function' ? {} : (options || {});
    const cb = typeof options === 'function' ? options : callback;
    resolver(hostname, { ...opts, all: true }, (err, addresses) => {
      if (err) return cb(err);
      if (!addresses || !addresses.length || addresses.some((a) => isPrivateAddress(a.address))) {
        return cb(Object.assign(new Error('private_address_forbidden'), { code: 'private_address_forbidden' }));
      }
      return opts.all ? cb(null, addresses) : cb(null, addresses[0].address, addresses[0].family);
    });
  };
}
const safeLookup = createSafeLookup();

function guardedHttpsAgent() {
  return new https.Agent({ lookup: safeLookup, keepAlive: false });
}

module.exports = { isPrivateAddress, forbiddenHostReason, forbiddenUrlReason, createSafeLookup, safeLookup, guardedHttpsAgent };
