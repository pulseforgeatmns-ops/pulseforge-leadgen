'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 — in-process PDF text-layer extraction (pdfjs-dist).
 *
 * This module is the work that runs inside the isolated worker thread (see
 * anchorProcurementDocuments.extractPdfText); it holds no network, database or secret access and is
 * safe to require without side effects. Untrusted-document posture: no eval (type-4 functions use
 * pdf.js's interpreter), no XFA, no scripting (pdf.js scripting exists only in its viewer layer and
 * is never loaded), no font loading, no image decoding, no auto-fetch of external resources, text
 * layer only.
 */

let pdfjsPromise = null;
function loadPdfjs() {
  if (!pdfjsPromise) pdfjsPromise = import('pdfjs-dist/legacy/build/pdf.mjs');
  return pdfjsPromise;
}

const OPEN_OPTIONS = Object.freeze({
  isEvalSupported: false,
  enableXfa: false,
  disableFontFace: true,
  useSystemFonts: false,
  useWorkerFetch: false,
  disableAutoFetch: true,
  disableStream: true,
  maxImageSize: 0,
  verbosity: 0,
  stopAtErrors: false,
});

async function extractTextInProcess(buffer, limits) {
  if (!buffer || buffer.length < 8 || Buffer.from(buffer.subarray(0, 5)).toString('latin1') !== '%PDF-') return { ok: false, reason: 'not_a_pdf' };
  if (buffer.length > limits.pdfMaxBytes) return { ok: false, reason: 'resource_too_large' };
  let task = null;
  try {
    const pdfjs = await loadPdfjs();
    task = pdfjs.getDocument({ ...OPEN_OPTIONS, data: new Uint8Array(buffer) });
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
    const cleaned = text.split('\n').map((l) => l.replace(/[ \t]+/g, ' ').trim()).filter(Boolean).join('\n').slice(0, limits.textMaxChars);
    if (cleaned.replace(/\s/g, '').length < 80) return { ok: false, reason: 'pdf_no_text_layer' };
    return { ok: true, text: cleaned, pages: doc.numPages, truncated: doc.numPages > pageCount };
  } catch (err) {
    if (err?.name === 'PasswordException') return { ok: false, reason: 'pdf_encrypted' };
    return { ok: false, reason: 'pdf_unreadable' };
  } finally {
    try { await task?.destroy?.(); } catch { /* best effort */ }
  }
}

module.exports = { OPEN_OPTIONS, extractTextInProcess };
