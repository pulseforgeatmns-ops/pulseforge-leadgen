'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 — bounded retrieval of official procurement resources
 * (HTML listings and PDF solicitation documents) and bounded PDF text extraction.
 *
 * Every hop is checked against the authority registry (exact host + procurement path pattern) and the
 * network guard BEFORE it is requested; size, time, redirect and page limits are enforced; there is no
 * OCR and no browser. A PDF without a text layer is refused, never guessed at.
 */

const path = require('node:path');
const { Worker } = require('node:worker_threads');
const axios = require('axios');
const guard = require('./anchorProcurementNetworkGuard');
const verifier = require('./anchorProcurementPageVerifier');

const LIMITS = Object.freeze({
  listingMaxBytes: 1_500_000,
  pdfMaxBytes: 3_000_000,
  fetchTimeoutMs: 8_000,
  pdfProcessMs: 6_000,
  pdfMaxPages: 12,
  textMaxChars: 60_000,
});

async function defaultFetchBytesOnce(url, { maxBytes, timeoutMs }) {
  const response = await axios.get(url, {
    timeout: timeoutMs,
    maxContentLength: maxBytes,
    maxBodyLength: maxBytes,
    maxRedirects: 0, // redirects are followed by us, one validated hop at a time
    responseType: 'arraybuffer',
    httpsAgent: guard.guardedHttpsAgent(),
    headers: { 'User-Agent': 'PulseforgeTriggerResearch/1.0' },
    validateStatus: () => true,
  });
  return {
    status: response.status,
    location: response.headers?.location || null,
    contentType: String(response.headers?.['content-type'] || ''),
    body: response.data,
  };
}

function toBuffer(body) {
  if (Buffer.isBuffer(body)) return body;
  if (body instanceof ArrayBuffer) return Buffer.from(body);
  if (ArrayBuffer.isView(body)) return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
  if (typeof body === 'string') return Buffer.from(body, 'utf8');
  return Buffer.alloc(0);
}

/**
 * Retrieve one official resource. `kind` is 'html' or 'pdf'. Returns
 * { status:'retrieved', buffer, finalUrl, contentType, chain, observedAt } or a refusal/failure.
 */
async function fetchOfficialResource(url, { kind, allowlist, fetchOnce, beforeRequest, maxHops = verifier.MAX_REDIRECT_HOPS, limits = LIMITS } = {}) {
  const observedAt = new Date().toISOString();
  const maxBytes = kind === 'pdf' ? limits.pdfMaxBytes : limits.listingMaxBytes;
  const once = fetchOnce || ((u) => defaultFetchBytesOnce(u, { maxBytes, timeoutMs: limits.fetchTimeoutMs }));
  const chain = [];
  let current = url;
  for (let hop = 0; hop <= maxHops; hop += 1) {
    const authority = verifier.authorityFor(current, allowlist);
    if (!authority.ok) {
      return { status: 'refused', reason: hop === 0 ? authority.reason : 'redirect_not_authoritative', detail: authority.reason, chain, observedAt };
    }
    try {
      beforeRequest?.(current);
    } catch (err) {
      return { status: 'refused', reason: err.code || 'request_not_allowed', chain, observedAt };
    }
    let response;
    try {
      response = await once(current);
    } catch (err) {
      return { status: 'inaccessible', reason: err.code || 'fetch_failed', chain, observedAt };
    }
    chain.push({ url: current, status: response.status });
    if (verifier.REDIRECT_STATUSES.has(Number(response.status))) {
      if (!response.location) return { status: 'inaccessible', httpStatus: response.status, reason: 'redirect_without_location', chain, observedAt };
      try { current = new URL(response.location, current).toString(); } catch {
        return { status: 'refused', reason: 'redirect_not_authoritative', detail: 'location_invalid', chain, observedAt };
      }
      continue;
    }
    if (!(response.status >= 200 && response.status < 300)) {
      return { status: 'inaccessible', httpStatus: response.status, reason: null, chain, observedAt };
    }
    const buffer = toBuffer(response.body);
    if (buffer.length > maxBytes) return { status: 'refused', reason: 'resource_too_large', chain, observedAt };
    if (!buffer.length) return { status: 'inaccessible', httpStatus: response.status, reason: 'empty_body', chain, observedAt };
    const contentType = String(response.contentType || '').toLowerCase();
    if (kind === 'pdf') {
      // A PDF is identified by its bytes, never by name or header alone.
      if (buffer.subarray(0, 5).toString('latin1') !== '%PDF-') {
        return { status: 'refused', reason: 'not_a_pdf', detail: contentType.slice(0, 40), chain, observedAt };
      }
    } else if (contentType && !/html|text\//.test(contentType)) {
      return { status: 'refused', reason: 'not_html', detail: contentType.slice(0, 40), chain, observedAt };
    }
    return { status: 'retrieved', httpStatus: response.status, buffer, contentType, finalUrl: current, chain, observedAt };
  }
  return { status: 'refused', reason: 'too_many_redirects', chain, observedAt };
}

const WORKER_PATH = path.join(__dirname, 'anchorProcurementPdfWorker.js');
// A runaway or hostile document is contained by the worker's heap limits as well as its wall clock.
const WORKER_RESOURCE_LIMITS = Object.freeze({ maxOldGenerationSizeMb: 192, maxYoungGenerationSizeMb: 32, stackSizeMb: 4 });

/**
 * Text layer of a PDF. No OCR. Extraction runs in a dedicated worker thread with its own heap limit,
 * an empty environment (no secrets) and a hard wall-clock limit enforced by `worker.terminate()`, so a
 * parser that never yields is actually killed (not just abandoned). `workerPath` is a test seam only;
 * production callers never supply it. Returns { ok:true, text, pages, truncated } or { ok:false, reason }.
 */
async function extractPdfText(buffer, { limits = LIMITS, workerPath = WORKER_PATH } = {}) {
  if (!buffer || buffer.length < 8 || buffer.subarray(0, 5).toString('latin1') !== '%PDF-') return { ok: false, reason: 'not_a_pdf' };
  if (buffer.length > limits.pdfMaxBytes) return { ok: false, reason: 'resource_too_large' };
  const bytes = new Uint8Array(buffer); // a copy: the worker owns its bytes
  let worker = null;
  let timer = null;
  try {
    worker = new Worker(workerPath, { workerData: { bytes, limits }, env: {}, resourceLimits: WORKER_RESOURCE_LIMITS, stdout: true, stderr: true });
    return await new Promise((resolve) => {
      let settled = false;
      const done = (value) => { if (!settled) { settled = true; resolve(value); } };
      timer = setTimeout(() => done({ ok: false, reason: 'pdf_processing_timeout' }), limits.pdfProcessMs);
      worker.once('message', (message) => done(message && typeof message.ok === 'boolean' ? message : { ok: false, reason: 'pdf_unreadable' }));
      worker.once('error', (err) => done({ ok: false, reason: err?.code === 'ERR_WORKER_OUT_OF_MEMORY' ? 'pdf_resource_limit' : 'pdf_unreadable' }));
      worker.once('exit', () => done({ ok: false, reason: 'pdf_unreadable' }));
    });
  } catch {
    return { ok: false, reason: 'pdf_unreadable' };
  } finally {
    clearTimeout(timer);
    // terminate() interrupts a running isolate; awaiting it confirms the thread has ended.
    if (worker) { try { await worker.terminate(); } catch { /* already gone */ } }
  }
}

module.exports = { LIMITS, WORKER_RESOURCE_LIMITS, fetchOfficialResource, extractPdfText };
