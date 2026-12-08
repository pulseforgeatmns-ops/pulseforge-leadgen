'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 — bounded retrieval of official procurement resources
 * (HTML listings and PDF solicitation documents) and bounded PDF text extraction.
 *
 * Every hop is checked against the authority registry (exact host + procurement path pattern) and the
 * network guard BEFORE it is requested; size, time, redirect and page limits are enforced; there is no
 * OCR and no browser. A PDF without a text layer is refused, never guessed at.
 */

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
async function fetchOfficialResource(url, { kind, allowlist, fetchOnce, maxHops = verifier.MAX_REDIRECT_HOPS, limits = LIMITS } = {}) {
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

let pdfjsPromise = null;
function loadPdfjs() {
  if (!pdfjsPromise) pdfjsPromise = import('pdfjs-dist/legacy/build/pdf.mjs');
  return pdfjsPromise;
}

function withTimeout(promise, ms, onTimeout) {
  let timer;
  const timeout = new Promise((_, reject) => { timer = setTimeout(() => { onTimeout?.(); reject(Object.assign(new Error('pdf_processing_timeout'), { code: 'pdf_processing_timeout' })); }, ms); });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

/**
 * Text layer of a PDF. No OCR. Returns { ok:true, text, pages, truncated } or { ok:false, reason }.
 * Lines are rebuilt from text positions; the caller must tolerate PDF word-fragment spacing.
 */
async function extractPdfText(buffer, { limits = LIMITS } = {}) {
  if (!buffer || buffer.length < 8 || buffer.subarray(0, 5).toString('latin1') !== '%PDF-') return { ok: false, reason: 'not_a_pdf' };
  if (buffer.length > limits.pdfMaxBytes) return { ok: false, reason: 'resource_too_large' };
  let task = null;
  try {
    const pdfjs = await loadPdfjs();
    task = pdfjs.getDocument({
      data: new Uint8Array(buffer), isEvalSupported: false, disableFontFace: true, useSystemFonts: false,
      useWorkerFetch: false, verbosity: 0, stopAtErrors: false,
    });
    const run = (async () => {
      const doc = await task.promise;
      const pageCount = Math.min(doc.numPages, limits.pdfMaxPages);
      let text = '';
      for (let n = 1; n <= pageCount && text.length < limits.textMaxChars; n += 1) {
        const page = await doc.getPage(n);
        const content = await page.getTextContent();
        let lastY = null;
        let line = '';
        const lines = [];
        for (const item of content.items) {
          if (typeof item.str !== 'string') continue;
          const y = item.transform?.[5];
          if (lastY !== null && Math.abs(y - lastY) > 2.5) { lines.push(line); line = ''; }
          line += item.str + (item.hasEOL ? '\n' : ' ');
          lastY = y;
        }
        lines.push(line);
        text += `${lines.join('\n')}\n`;
        page.cleanup?.();
      }
      return { text, pages: doc.numPages, truncated: doc.numPages > pageCount };
    })();
    const result = await withTimeout(run, limits.pdfProcessMs, () => task?.destroy?.());
    const cleaned = result.text.split('\n').map((l) => l.replace(/[ \t]+/g, ' ').trim()).filter(Boolean).join('\n').slice(0, limits.textMaxChars);
    if (cleaned.replace(/\s/g, '').length < 80) return { ok: false, reason: 'pdf_no_text_layer' };
    return { ok: true, text: cleaned, pages: result.pages, truncated: result.truncated };
  } catch (err) {
    if (err?.code === 'pdf_processing_timeout') return { ok: false, reason: 'pdf_processing_timeout' };
    if (err?.name === 'PasswordException') return { ok: false, reason: 'pdf_encrypted' };
    return { ok: false, reason: 'pdf_unreadable' };
  } finally {
    try { task?.destroy?.(); } catch { /* best effort */ }
  }
}

module.exports = { LIMITS, fetchOfficialResource, extractPdfText };
