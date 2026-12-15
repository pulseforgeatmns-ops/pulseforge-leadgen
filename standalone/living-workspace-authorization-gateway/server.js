'use strict';

const https = require('node:https');
const { createGovernedDraftGateway } = require('./gateway');
const { createCallerAuthority } = require('./callerAuthority');

// This module is intentionally absent from the application startup graph.
function createGatewayServer({ tls, pool, fingerprints, sessionAuthority,
  enabled = false, logger = () => {} } = {}) {
  if (!enabled || !tls?.key || !tls?.cert || !tls?.ca || !pool || !sessionAuthority)
    throw new Error('gateway_disabled_or_trust_dependencies_missing');
  const callers = createCallerAuthority({ fingerprints });
  const gateway = createGovernedDraftGateway({ pool, callerAuthority: callers,
    sessionAuthority, enabled: true });
  const server = https.createServer({ ...tls, requestCert: true,
    rejectUnauthorized: true }, async (req, res) => {
    res.setHeader('content-type', 'application/json');
    const proof = callers.authenticate(req.socket);
    if (!proof) { res.writeHead(401); res.end('{"ok":false,"code":"unauthenticated_caller"}'); return; }
    if (req.method === 'GET' && req.url === '/health') {
      res.end('{"ok":true}'); return;
    }
    if (req.method !== 'POST' || req.url !== '/v1/governed-draft-operation') {
      res.writeHead(404); res.end('{"ok":false,"code":"unavailable"}'); return;
    }
    let body = '';
    try {
      for await (const chunk of req) {
        body += chunk;
        if (Buffer.byteLength(body) > 16384) throw new Error('request_too_large');
      }
      const payload = JSON.parse(body);
      if (!payload || !['args|envelope','args|envelope|sessionRef']
        .includes(Object.keys(payload).sort().join('|')))
        throw new Error('invalid_request');
      const result = await gateway.execute({ callerProof: proof, ...payload });
      // Only operation, outcome and status are logged. No claim, key, content,
      // recipient, session identifier, or error stack is exposed.
      logger({ event: 'governed_draft_gateway', outcome: result.ok ? 'ok' : 'refused',
        operation: 'redacted' });
      res.writeHead(result.ok ? 200 : 403);
      res.end(JSON.stringify(result));
    } catch {
      res.writeHead(400); res.end('{"ok":false,"code":"invalid_request"}');
    }
  });
  server.requestTimeout = 10000;
  server.headersTimeout = 10000;
  server.timeout = 10000;
  return server;
}

// The production workload/session adapters and credentials are intentionally
// not provisioned in 004R. An external service bootstrap must inject them.
module.exports = Object.freeze({ createGatewayServer });
