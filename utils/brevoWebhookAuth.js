'use strict';

const { createHash, createHmac, timingSafeEqual } = require('node:crypto');

const SIGNATURE_HEADERS = new Set([
  'x-brevo-signature', 'x-sib-signature', 'x-sendinblue-signature', 'x-mailin-signature',
]);

// Compare fixed-width digests even when the supplied and configured lengths differ.
function equal(left, right) {
  const digest = value => createHash('sha256').update(value).digest();
  return timingSafeEqual(digest(left), digest(right));
}

function authenticated(req, env = process.env) {
  // Node can discard duplicate Authorization fields in req.headers.
  const credentials = [];
  for (let i = 0; i < req.rawHeaders.length; i += 2) {
    const name = req.rawHeaders[i].toLowerCase();
    if (name === 'authorization' || SIGNATURE_HEADERS.has(name)) {
      credentials.push([name, req.rawHeaders[i + 1]]);
    }
  }
  if (credentials.length !== 1) return false;
  const [[name, value]] = credentials;
  if (name === 'authorization') {
    const match = /^Bearer ([A-Za-z0-9._~+/-]+=*)$/i.exec(value);
    const token = env.BREVO_WEBHOOK_TOKEN;
    if (!match || !token?.trim()) return false;
    if (equal(token, env.BREVO_API_KEY || '') || equal(token, env.BREVO_WEBHOOK_SECRET || '')) return false;
    return equal(match[1], token);
  }
  const secret = env.BREVO_WEBHOOK_SECRET;
  if (!secret?.trim() || !Buffer.isBuffer(req.rawBody)) return false;
  const match = /^(?:sha256=)?([0-9a-fA-F]{64}|[a-zA-Z0-9+/]{43}=)$/.exec(value);
  if (!match) return false;
  const mac = createHmac('sha256', secret).update(req.rawBody);
  return match[1].length === 64
    ? equal(match[1].toLowerCase(), mac.digest('hex'))
    : equal(match[1], mac.digest('base64'));
}

function requireBrevoWebhookAuth(req, res, next) {
  if (!authenticated(req)) return res.status(401).json({ error: 'Unauthorized' });
  // Validate credentials on production without inventing or ingesting a provider event.
  if (req.get('x-pulseforge-webhook-check') === '1' && req.rawBody?.toString() === '{}') {
    return res.status(204).end();
  }
  return next();
}

module.exports = { requireBrevoWebhookAuth };
