'use strict';

/**
 * Brevo email transport — provider boundary only.
 * Accepts execution-ready send commands; no mission or campaign logic.
 */

const axios = require('axios');
const { withEmailAuthorization } = require('../../../utils/callEligibility');

/**
 * @param {object} input
 * @param {string} input.toEmail
 * @param {string} [input.toName]
 * @param {string} input.subject
 * @param {string} input.body
 * @param {string[]} [input.tags]
 * @param {string} [input.idempotencyKey]
 * @param {object} [input.sender] - { name, email }
 * @param {string} [input.apiKey]
 * @returns {Promise<{ success: boolean, messageId?: string|null, providerMessageId?: string|null, error?: string, providerErrorCode?: string, providerErrorMessage?: string, brevoResponse?: object }>}
 */
async function sendEmail(input = {}) {
  const toEmail = String(input.toEmail || '').trim();
  const toName = input.toName != null ? String(input.toName) : '';
  const subject = String(input.subject || '');
  const body = String(input.body || '');
  const tags = Array.isArray(input.tags) ? input.tags : [];
  const apiKey = input.apiKey || process.env.BREVO_API_KEY;
  if (input.requireExplicitSender === true && (!input.sender || !input.sender.email)) {
    return {
      success: false,
      providerErrorCode: 'missing_explicit_sender',
      providerErrorMessage: 'Canonical AMO execution requires an explicit sender object.',
      error: 'Canonical AMO execution requires an explicit sender object.',
    };
  }
  const sender = input.sender || {
    name: process.env.BREVO_SENDER_NAME || process.env.FROM_NAME || 'Pulseforge',
    email: process.env.BREVO_SENDER_EMAIL || process.env.FROM_EMAIL || 'hello@gopulseforge.com',
  };

  if (!toEmail) {
    return {
      success: false,
      providerErrorCode: 'missing_recipient',
      providerErrorMessage: 'toEmail is required',
      error: 'toEmail is required',
    };
  }
  if (!apiKey) {
    return {
      success: false,
      providerErrorCode: 'missing_api_key',
      providerErrorMessage: 'BREVO_API_KEY not set',
      error: 'BREVO_API_KEY not set',
    };
  }

  const payload = {
    sender: { name: sender.name, email: sender.email },
    to: [{ email: toEmail, name: toName }],
    subject,
    htmlContent: '<html><body style="font-family:Georgia,serif;font-size:16px;line-height:1.6;color:#1a1a1a;max-width:560px;margin:0 auto;padding:20px;">'
      + body.replace(/\n/g, '<br>') + '</body></html>',
    textContent: body,
  };
  if (tags.length) payload.tags = tags.map(String);
  if (input.idempotencyKey) payload.headers = { 'Idempotency-Key': String(input.idempotencyKey) };
  if (input.anchorThread !== undefined) {
    const refs=input.anchorThread,auth=input.outreachAuthorization;
    if (String(auth?.clientId)!=='10' || !auth?.prospectId || !input.governedRecoveryContext?.itemId
      || !input.idempotencyKey || !Array.isArray(refs) || !refs.length || refs.length>3
      || new Set(refs).size!==refs.length ||
      !refs.every(ref=>typeof ref==='string' && /^<[a-zA-Z0-9._+-]{1,200}@[a-zA-Z0-9.-]{1,180}>$/.test(ref)))
      throw Object.assign(Error('Invalid Anchor thread'),{code:'anchor_thread_invalid'});
    payload.headers['In-Reply-To']=refs.at(-1);
    payload.headers.References=refs.join(' ');
  }

  // The same immutable request is checked and submitted; a reconstructed
  // logical command alone is not evidence of the actual provider recipients.
  const freezePayload = value => {
    if (value && typeof value === 'object') { Object.values(value).forEach(freezePayload); Object.freeze(value); }
    return value;
  };
  freezePayload(payload);
  let providerBoundaryCrossed = false;
  let failureStage = 'authorization';
  try {
    const identity = input.outreachAuthorization || {};
    if (!identity.prospectId || !identity.clientId) throw Object.assign(new Error('CRM identity is required before outreach'), { code: 'outreach_identity_required' });
    const pool = identity.pool || require('../../../db');
    return await withEmailAuthorization(pool, [{ prospectId: identity.prospectId, clientId: identity.clientId }], async () => {
      // Waiting for CRM authorization can cross the one-use deadline.
      if (input.exactExpiresAt !== undefined && !(Date.now() < Date.parse(input.exactExpiresAt))) {
        throw Object.assign(Error('Expired exact send'), { code: 'exact_send_expired' });
      }
      failureStage = 'provider_request';
      providerBoundaryCrossed = true;
      if (input.providerBoundary && typeof input.providerBoundary.markCrossed === 'function') {
        input.providerBoundary.markCrossed();
      }
      const res = await axios.post('https://api.brevo.com/v3/smtp/email', payload, {
        headers: { 'api-key': apiKey, 'Content-Type': 'application/json' },
        timeout: 15000,
        ...(input.exactExpiresAt !== undefined ? { maxRedirects: 0 } : {}),
      });

      const messageId =
        res.data?.messageId
        || res.data?.messageID
        || res.data?.message_id
        || res.data?.messageIds?.[0]
        || res.headers?.['message-id']
        || res.headers?.['x-message-id']
        || null;

      // The authorization transaction commits after this callback returns.
      // A lost COMMIT response must remain post-provider uncertainty.
      failureStage = 'authorization_commit';
      return {
        success: true,
        messageId,
        providerMessageId: messageId,
        brevoResponse: res.data || null,
      };
    }, { context: input.governedRecoveryContext, command: {
      toEmail, subject, body, sender, idempotencyKey: input.idempotencyKey, actualPayload: payload,
      credentialOverride: Object.hasOwn(input, 'apiKey'),
      // Reject unchecked recipient extensions rather than silently authorizing them.
      cc: input.cc, bcc: input.bcc, recipients: input.recipients,
    } });
  } catch (err) {
    const errorDetail = err.response?.data || err.message;
    const providerErrorMessage = typeof errorDetail === 'string'
      ? errorDetail
      : JSON.stringify(errorDetail);
    const providerErrorCode = err.code || (err.response?.status
      ? `brevo_http_${err.response.status}`
      : 'brevo_request_failed');
    return {
      success: false,
      error: providerErrorMessage,
      providerErrorCode,
      providerErrorMessage,
      providerBoundaryCrossed,
      failureStage,
    };
  }
}

Object.defineProperty(sendEmail, 'providerBoundaryInstrumentation', { value: 'brevo_http_v1' });

module.exports = {
  sendEmail,
};
