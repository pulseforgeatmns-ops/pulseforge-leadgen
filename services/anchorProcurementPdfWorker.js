'use strict';

// Worker-thread entry: extract one PDF's text layer and post the result. The parent terminates this
// thread on timeout, so even a non-yielding parser cannot outlive its limit.
const { parentPort, workerData } = require('node:worker_threads');
const { extractTextInProcess } = require('./anchorProcurementPdfText');

extractTextInProcess(Buffer.from(workerData.bytes), workerData.limits)
  .then((result) => parentPort.postMessage(result))
  .catch(() => parentPort.postMessage({ ok: false, reason: 'pdf_unreadable' }));
