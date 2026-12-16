'use strict';

// Server-only, inactive mTLS client. Credentials are injected by the caller;
// no browser bundle, route or application startup imports this module.
const https = require('node:https');
const { createHash } = require('node:crypto');
const evidence = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

// Render's internal service address is a single DNS label with a generated
// four-character suffix (for example, gateway-ne5j). An exact operator-owned
// hostname is still required; DNS locality is not an authorization check.
const renderInternalHost = host => host.length <= 63
  && /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?-[a-z0-9]{4}$/.test(host);
function createGatewayClient({ enabled = false, url, tls, timeoutMs = 10000,
  expectedGatewayHost, allowLoopbackForIsolatedTests = false,
  testLookup, logger = () => {} } = {}) {
  if (!enabled) return Object.freeze({ execute: async () =>
    ({ ok:false, code:'gateway_disabled' }) });
  let target;
  try { target = new URL(url); } catch { throw new Error('gateway_configuration_invalid'); }
  const isolatedTestTransport = process.env.NODE_ENV !== 'production';
  const loopback = isolatedTestTransport && allowLoopbackForIsolatedTests === true
    && target.hostname === '127.0.0.1';
  const renderHost = renderInternalHost(target.hostname)
    && expectedGatewayHost === target.hostname;
  if (typeof url !== 'string' || url !== target.href
    || target.protocol !== 'https:' || !(loopback || renderHost)
    || !target.port || !/^\d+$/.test(target.port)
    || target.pathname !== '/v1/governed-draft-operation'
    || target.search || target.hash || target.username || target.password
    || !tls?.key || !tls?.cert || !tls?.ca
    || (renderHost && tls.servername && tls.servername !== target.hostname)
    || (testLookup && (!isolatedTestTransport || typeof testLookup !== 'function'))
    || !Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 10000)
    throw new Error('gateway_configuration_invalid');
  async function execute({ envelope, args = {}, sessionRef } = {}) {
    const claim = evidence.decodeCanonical(envelope?.payload);
    if (!claim || !evidence.validClaim(claim, Date.now())
      || typeof sessionRef !== 'string' || !sessionRef || sessionRef.length > 512)
      return { ok:false, code:'gateway_request_invalid' };
    const body = JSON.stringify({ args, envelope, sessionRef });
    if (Buffer.byteLength(body) > 16384) return { ok:false, code:'gateway_request_invalid' };
    const correlation = createHash('sha256').update(claim.requestId).digest('hex').slice(0,16);
    try {
      const result = await new Promise((resolve, reject) => {
        const req = https.request(target, { method:'POST', key:tls.key, cert:tls.cert,
          servername:tls.servername || target.hostname,
          ca:tls.ca, rejectUnauthorized:true,
          ...(testLookup ? {lookup:testLookup} : {}),
          headers:{ 'content-type':'application/json', 'content-length':Buffer.byteLength(body) } }, res => {
          let data='';
          res.on('data',chunk=>{
            data += chunk;
            if (Buffer.byteLength(data) > 1048576) req.destroy(new Error('response_limit'));
          });
          res.on('end',()=>{
            try {
              const parsed = JSON.parse(data);
              if (![200,403].includes(res.statusCode) || typeof parsed?.ok !== 'boolean')
                throw new Error('gateway_response_invalid');
              resolve(parsed);
            } catch (error) { reject(error); }
          });
        });
        req.setTimeout(timeoutMs,()=>req.destroy(new Error('gateway_timeout')));
        req.on('error',reject); req.end(body);
      });
      logger({ event:'governed_draft_gateway_client', correlation,
        outcome:result.ok ? 'ok' : 'refused' });
      return result;
    } catch {
      logger({ event:'governed_draft_gateway_client', correlation,
        outcome:'unavailable' });
      return { ok:false, code:'gateway_unavailable' };
    }
  }
  return Object.freeze({ execute });
}
module.exports = Object.freeze({ createGatewayClient });
